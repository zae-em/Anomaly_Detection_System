"""
Concept drift detection for monitoring model performance degradation.
Implements multiple drift detection algorithms: ADWIN, DDM, EDDM, Page-Hinkley.
"""

import numpy as np
from river import drift
from typing import Optional, List, Tuple, Dict, Any
from dataclasses import dataclass
from enum import Enum

from ..utils.logger import get_logger
from ..utils.metrics import get_metrics


class DriftMethod(Enum):
    """Supported drift detection methods."""
    ADWIN = "adwin"
    DDM = "ddm"
    EDDM = "eddm"
    PAGE_HINKLEY = "page_hinkley"


@dataclass
class DriftResult:
    """Result of drift detection."""
    detected: bool
    warning: bool
    method: str
    confidence: float
    drift_index: int
    change_point: Optional[int] = None


class DriftDetector:
    """
    Concept drift detection using multiple algorithms.
    Monitors data distribution changes and triggers model retraining.
    """

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.logger = get_logger("drift_detector")
        self.metrics = get_metrics()

        self.enabled = config.get("enabled", True)
        self.method = config.get("method", "adwin")

        # Initialize drift detector
        self.detector = self._create_detector()

        # State tracking
        self.sample_count = 0
        self.drift_history: List[DriftResult] = []
        self.warning_detected = False
        self.last_drift_time = None

        # Performance tracking
        self.accuracy_window: List[float] = []
        self.window_size = 100

    def _create_detector(self):
        """Create drift detector instance based on configuration."""
        if not self.enabled:
            return None

        if self.method == "adwin":
            adwin_config = self.config.get("adwin", {})
            return drift.ADWIN(
                delta=adwin_config.get("delta", 0.002),
                max_buckets=adwin_config.get("max_buckets", 10),
                min_window_length=adwin_config.get("min_window_length", 10),
            )

        elif self.method == "ddm":
            ddm_config = self.config.get("ddm", {})
            return drift.DDM(
                warn_level=ddm_config.get("warning_level", 2.0),
                alarm_level=ddm_config.get("drift_level", 3.0),
                min_num_instances=ddm_config.get("min_num_instances", 30),
            )

        elif self.method == "eddm":
            return drift.EDDM()

        elif self.method == "page_hinkley":
            ph_config = self.config.get("page_hinkley", {})
            return drift.PageHinkley(
                alpha=ph_config.get("alpha", 0.005),
                threshold=ph_config.get("threshold", 50.0),
                burn_in=ph_config.get("burn_in", 50),
            )

        else:
            self.logger.warning(f"Unknown drift method: {self.method}, defaulting to ADWIN")
            return drift.ADWIN()

    def update(
        self,
        value: float,
        prediction: Optional[int] = None,
        actual: Optional[int] = None
    ) -> DriftResult:
        """
        Update drift detector with new observation.

        Args:
            value: Raw value or error to monitor
            prediction: Model prediction (for error-based detection)
            actual: Actual value (for error-based detection)

        Returns:
            DriftResult indicating if drift was detected
        """
        if not self.enabled or self.detector is None:
            return DriftResult(
                detected=False,
                warning=False,
                method=self.method,
                confidence=0.0,
                drift_index=self.sample_count
            )

        self.sample_count += 1

        # Calculate error if predictions provided
        error = value
        if prediction is not None and actual is not None:
            error = float(prediction != actual)

        # Update detector
        self.detector.update(error)

        # Check for drift
        detected = self.detector.drift_detected
        warning = self.detector.warning_detected

        result = DriftResult(
            detected=detected,
            warning=warning,
            method=self.method,
            confidence=self._calculate_confidence(error),
            drift_index=self.sample_count,
        )

        # Handle drift detection
        if detected:
            self.logger.warning(f"Concept drift detected at sample {self.sample_count}")
            self.drift_history.append(result)
            self.metrics.record_drift(method=self.method, probability=result.confidence)
            self.warning_detected = False
            self.last_drift_time = self.sample_count

        elif warning and not self.warning_detected:
            self.logger.info(f"Drift warning at sample {self.sample_count}")
            self.warning_detected = True

        # Update performance window
        if prediction is not None and actual is not None:
            self._update_performance_window(prediction, actual)

        return result

    def _calculate_confidence(self, error: float) -> float:
        """Calculate confidence score for drift detection."""
        # For ADWIN, use current estimation
        if self.method == "adwin" and hasattr(self.detector, "estimation"):
            return abs(self.detector.estimation - error)

        # Simple confidence based on error magnitude
        return min(1.0, error * 2)

    def _update_performance_window(self, prediction: int, actual: int) -> None:
        """Update sliding window of performance metrics."""
        accuracy = float(prediction == actual)
        self.accuracy_window.append(accuracy)

        if len(self.accuracy_window) > self.window_size:
            self.accuracy_window.pop(0)

    def get_current_performance(self) -> Dict[str, float]:
        """Get current performance metrics."""
        if not self.accuracy_window:
            return {"accuracy": 0.0, "error_rate": 1.0}

        accuracy = np.mean(self.accuracy_window)
        return {
            "accuracy": accuracy,
            "error_rate": 1.0 - accuracy,
            "window_size": len(self.accuracy_window)
        }

    def reset(self) -> None:
        """Reset the drift detector state."""
        self.detector = self._create_detector()
        self.sample_count = 0
        self.warning_detected = False
        self.accuracy_window = []
        self.logger.info("Drift detector reset")

    def is_retraining_needed(self) -> bool:
        """Determine if model retraining is recommended."""
        # Check if drift was recently detected
        if self.last_drift_time:
            samples_since_drift = self.sample_count - self.last_drift_time
            if samples_since_drift < 100:
                return True

        # Check performance degradation
        perf = self.get_current_performance()
        threshold = self.config.get("alert_threshold", 0.7)
        if perf["accuracy"] < threshold and len(self.accuracy_window) > 50:
            return True

        return False

    def get_statistics(self) -> Dict[str, Any]:
        """Get drift detection statistics."""
        return {
            "method": self.method,
            "enabled": self.enabled,
            "sample_count": self.sample_count,
            "drift_count": len(self.drift_history),
            "last_drift_index": self.last_drift_time,
            "warning_active": self.warning_detected,
            "performance": self.get_current_performance(),
        }


class MultiMethodDriftDetector:
    """Drift detection using multiple methods simultaneously."""

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.logger = get_logger("multi_drift_detector")

        # Create individual detectors
        self.detectors: Dict[str, DriftDetector] = {}

        # Enable multiple methods if configured
        methods = config.get("methods", ["adwin"])
        if isinstance(methods, str):
            methods = [methods]

        for method in methods:
            method_config = config.copy()
            method_config["method"] = method
            self.detectors[method] = DriftDetector(method_config)

    def update(
        self,
        value: float,
        prediction: Optional[int] = None,
        actual: Optional[int] = None
    ) -> Dict[str, DriftResult]:
        """
        Update all drift detectors.

        Returns:
            Dictionary of results from each detector
        """
        results = {}
        for name, detector in self.detectors.items():
            results[name] = detector.update(value, prediction, actual)

        return results

    def is_retraining_needed(self) -> Tuple[bool, str]:
        """
        Check if any detector indicates retraining is needed.

        Returns:
            Tuple of (needed, triggering_method)
        """
        for name, detector in self.detectors.items():
            if detector.is_retraining_needed():
                return True, name

        return False, ""

    def reset(self) -> None:
        """Reset all detectors."""
        for detector in self.detectors.values():
            detector.reset()

    def get_statistics(self) -> Dict[str, Any]:
        """Get statistics from all detectors."""
        return {
            name: detector.get_statistics()
            for name, detector in self.detectors.items()
        }
