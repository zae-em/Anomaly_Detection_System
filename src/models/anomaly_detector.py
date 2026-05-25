"""
Core anomaly detection models with support for multiple algorithms.
Implements Isolation Forest, online learning, and ensemble methods.
"""

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.neighbors import LocalOutlierFactor
from sklearn.svm import OneClassSVM
from sklearn.preprocessing import StandardScaler
from river import anomaly, compose, preprocessing
from typing import Optional, Dict, Any, List, Tuple
import pickle
from pathlib import Path
import joblib

from ..utils.logger import get_logger
from ..utils.metrics import get_metrics


class AdaptiveThreshold:
    """Adaptive thresholding for reducing false positives."""

    def __init__(
        self,
        window_size: int = 1000,
        percentile: int = 95,
        min_threshold: float = 0.3,
        max_threshold: float = 0.9,
        decay_factor: float = 0.95,
        smoothing_factor: float = 0.1
    ):
        self.window_size = window_size
        self.percentile = percentile
        self.min_threshold = min_threshold
        self.max_threshold = max_threshold
        self.decay_factor = decay_factor
        self.smoothing_factor = smoothing_factor

        self.score_history: List[float] = []
        self.current_threshold: float = 0.5
        self.ema_score: float = 0.5

    def update_threshold(self, new_scores: List[float]) -> float:
        """
        Update the adaptive threshold based on recent scores.

        Args:
            new_scores: New anomaly scores to incorporate

        Returns:
            Updated threshold value
        """
        self.score_history.extend(new_scores)

        # Keep window bounded
        if len(self.score_history) > self.window_size:
            self.score_history = self.score_history[-self.window_size:]

        # Calculate percentile-based threshold
        if len(self.score_history) > 100:
            percentile_threshold = np.percentile(self.score_history, self.percentile)
            # Apply bounds
            percentile_threshold = np.clip(
                percentile_threshold,
                self.min_threshold,
                self.max_threshold
            )

            # Exponential moving average smoothing
            self.ema_score = (
                self.smoothing_factor * percentile_threshold +
                (1 - self.smoothing_factor) * self.ema_score
            )

            self.current_threshold = self.ema_score

        return self.current_threshold

    def is_anomaly(self, score: float) -> bool:
        """Check if a score exceeds the adaptive threshold."""
        return score > self.current_threshold

    def get_state(self) -> Dict[str, Any]:
        """Get current state for serialization."""
        return {
            "current_threshold": self.current_threshold,
            "ema_score": self.ema_score,
            "score_history_length": len(self.score_history),
        }


class AnomalyDetector:
    """
    Main anomaly detection class supporting multiple algorithms
    with adaptive thresholding and online learning.
    """

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.logger = get_logger("anomaly_detector")
        self.metrics = get_metrics()

        # Model type
        self.model_type = config.get("type", "isolation_forest")

        # Initialize models
        self.model = None
        self.online_model = None
        self.scaler = StandardScaler()

        # Ensemble models
        self.ensemble_models: Dict[str, Any] = {}

        # Adaptive threshold
        threshold_config = config.get("adaptive_thresholding", {})
        self.threshold = AdaptiveThreshold(
            window_size=threshold_config.get("window_size", 1000),
            percentile=threshold_config.get("percentile", 95),
            min_threshold=threshold_config.get("min_threshold", 0.3),
            max_threshold=threshold_config.get("max_threshold", 0.9),
        )

        # Training data for retraining
        self.training_buffer: List[np.ndarray] = []
        self.max_buffer_size = 10000

        self._initialize_models()

    def _initialize_models(self) -> None:
        """Initialize the detection models based on configuration."""
        if self.model_type == "isolation_forest":
            if_config = self.config.get("isolation_forest", {})
            self.model = IsolationForest(
                contamination=if_config.get("contamination", 0.1),
                n_estimators=if_config.get("n_estimators", 100),
                max_samples=if_config.get("max_samples", "auto"),
                max_features=if_config.get("max_features", 1.0),
                bootstrap=if_config.get("bootstrap", False),
                n_jobs=if_config.get("n_jobs", -1),
                random_state=if_config.get("random_state", 42),
            )

        # Initialize online learning model
        online_config = self.config.get("online_learning", {})
        if online_config.get("enabled", False):
            self.online_model = compose.Pipeline(
                preprocessing.StandardScaler(),
                anomaly.HalfSpaceTrees(
                    n_trees=online_config.get("n_trees", 25),
                    max_depth=online_config.get("max_depth", 15),
                    seed=online_config.get("seed", 42),
                )
            )

    def fit(self, X: np.ndarray) -> None:
        """
        Train the anomaly detection model.

        Args:
            X: Training data matrix
        """
        self.logger.info(f"Training model on {len(X)} samples")

        # Scale data for sklearn models
        X_scaled = self.scaler.fit_transform(X)

        if self.model is not None:
            self.model.fit(X_scaled)
            self.logger.info("Model training completed")

    def fit_partial(self, X: np.ndarray) -> None:
        """
        Incremental fit for online learning models.

        Args:
            X: New data samples
        """
        if self.online_model is not None:
            for x in X:
                self.online_model.learn_one(x)

            # Also add to training buffer
            self.training_buffer.extend(X)
            if len(self.training_buffer) > self.max_buffer_size:
                self.training_buffer = self.training_buffer[-self.max_buffer_size:]

    def predict(self, X: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
        """
        Predict anomaly scores and labels.

        Args:
            X: Input data

        Returns:
            Tuple of (anomaly_scores, predictions)
        """
        if len(X.shape) == 1:
            X = X.reshape(1, -1)

        X_scaled = self.scaler.transform(X)

        if self.model_type == "isolation_forest" and self.model is not None:
            # Isolation Forest returns -1 for anomalies, 1 for normal
            raw_scores = self.model.score_samples(X_scaled)
            # Convert to [0, 1] range where higher = more anomalous
            anomaly_scores = (1 - raw_scores) / 2

        elif self.online_model is not None:
            anomaly_scores = np.array([
                1 - self.online_model.score_one(x)
                for x in X
            ])
        else:
            # Fallback to simple z-score
            mean = np.mean(X, axis=0)
            std = np.std(X, axis=0)
            z_scores = np.abs((X - mean) / (std + 1e-8))
            anomaly_scores = np.mean(z_scores, axis=1)
            anomaly_scores = np.clip(anomaly_scores, 0, 1)

        # Apply adaptive threshold
        predictions = np.array([
            1 if self.threshold.is_anomaly(score) else 0
            for score in anomaly_scores
        ])

        # Update threshold with new scores
        self.threshold.update_threshold(anomaly_scores.tolist())

        return anomaly_scores, predictions

    def predict_one(self, x: np.ndarray) -> Tuple[float, int]:
        """
        Predict for a single sample.

        Args:
            x: Single data point

        Returns:
            Tuple of (anomaly_score, prediction)
        """
        if len(x.shape) == 0:
            x = np.array([x])

        scores, predictions = self.predict(x)
        return scores[0], predictions[0]

    def retrain(self, X: Optional[np.ndarray] = None) -> None:
        """
        Retrain the model with accumulated data.

        Args:
            X: Optional new training data (uses buffer if None)
        """
        self.logger.info("Starting model retraining")

        training_data = X if X is not None else np.array(self.training_buffer)

        if len(training_data) < 100:
            self.logger.warning("Insufficient data for retraining")
            return

        # Clear buffer
        self.training_buffer = []

        # Retrain model
        self.fit(training_data)

        self.logger.info("Model retraining completed")
        self.metrics.record_model_retrain(trigger="scheduled")

    def save_model(self, path: Path) -> None:
        """Save the model to disk."""
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)

        model_data = {
            "model": self.model,
            "scaler": self.scaler,
            "threshold_state": self.threshold.get_state(),
            "config": self.config,
        }

        joblib.dump(model_data, path)
        self.logger.info(f"Model saved to {path}")

    def load_model(self, path: Path) -> None:
        """Load a model from disk."""
        path = Path(path)

        if not path.exists():
            self.logger.error(f"Model file not found: {path}")
            return

        model_data = joblib.load(path)
        self.model = model_data["model"]
        self.scaler = model_data["scaler"]
        self.config = model_data["config"]

        self.logger.info(f"Model loaded from {path}")

    def get_feature_importance(self) -> Optional[Dict[str, float]]:
        """Get feature importance if available."""
        if hasattr(self.model, "feature_importances_"):
            return dict(enumerate(self.model.feature_importances_))
        return None


class EnsembleDetector:
    """Ensemble of multiple anomaly detectors for robust detection."""

    def __init__(
        self,
        detectors: List[AnomalyDetector],
        voting: str = "majority",
        weights: Optional[Dict[str, float]] = None
    ):
        """
        Initialize ensemble detector.

        Args:
            detectors: List of anomaly detectors
            voting: Voting strategy ('majority', 'weighted', 'unanimous')
            weights: Weights for each detector (for weighted voting)
        """
        self.detectors = detectors
        self.voting = voting
        self.weights = weights or {}

    def predict(self, X: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
        """
        Predict using ensemble voting.

        Args:
            X: Input data

        Returns:
            Tuple of (anomaly_scores, predictions)
        """
        all_scores = []
        all_predictions = []

        for detector in self.detectors:
            scores, preds = detector.predict(X)
            all_scores.append(scores)
            all_predictions.append(preds)

        all_scores = np.array(all_scores)
        all_predictions = np.array(all_predictions)

        # Combine predictions based on voting strategy
        if self.voting == "majority":
            predictions = (np.mean(all_predictions, axis=0) > 0.5).astype(int)
        elif self.voting == "unanimous":
            predictions = np.all(all_predictions, axis=0).astype(int)
        elif self.voting == "weighted":
            weighted_votes = np.zeros_like(all_predictions, dtype=float)
            for i, detector in enumerate(self.detectors):
                weight = self.weights.get(type(detector).__name__, 1.0)
                weighted_votes[i] = all_predictions[i] * weight
            predictions = (np.sum(weighted_votes, axis=0) > 0.5).astype(int)
        else:
            predictions = (np.mean(all_predictions, axis=0) > 0.5).astype(int)

        # Average scores
        anomaly_scores = np.mean(all_scores, axis=0)

        return anomaly_scores, predictions

    def fit(self, X: np.ndarray) -> None:
        """Train all detectors in the ensemble."""
        for detector in self.detectors:
            detector.fit(X)
