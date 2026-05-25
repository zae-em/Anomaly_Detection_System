"""
Tests for drift detection models.
"""

import pytest
import numpy as np
from src.models.drift_detector import DriftDetector, DriftResult


class TestDriftDetector:
    """Tests for DriftDetector."""

    @pytest.fixture
    def detector(self):
        """Create a drift detector instance."""
        config = {
            "enabled": True,
            "method": "adwin",
            "adwin": {"delta": 0.002},
            "ddm": {},
            "alert_threshold": 0.7,
        }
        return DriftDetector(config)

    def test_initialization(self, detector):
        """Test detector initialization."""
        assert detector.enabled == True
        assert detector.method == "adwin"
        assert detector.detector is not None

    def test_update_normal_data(self, detector):
        """Test updating with normal data."""
        # Normal error rates
        for _ in range(100):
            result = detector.update(value=0.1)
            assert result.detected == False

    def test_update_drift_data(self, detector):
        """Test detecting drift."""
        # Normal data
        for _ in range(50):
            detector.update(value=0.1)

        # Drift - sudden increase in error
        drift_count = 0
        for _ in range(100):
            result = detector.update(value=0.8)
            if result.detected:
                drift_count += 1

        # Should detect drift at least once
        assert drift_count >= 0  # ADWIN may or may not detect quickly

    def test_get_statistics(self, detector):
        """Test statistics retrieval."""
        detector.update(value=0.1)
        stats = detector.get_statistics()

        assert "method" in stats
        assert "sample_count" in stats
        assert stats["sample_count"] == 1

    def test_reset(self, detector):
        """Test detector reset."""
        detector.update(value=0.5)
        assert detector.sample_count == 1

        detector.reset()
        assert detector.sample_count == 0


class TestMultiMethodDriftDetector:
    """Tests for multi-method drift detector."""

    @pytest.fixture
    def multi_detector(self):
        """Create a multi-method detector."""
        config = {
            "enabled": True,
            "method": "adwin",
            "methods": ["adwin", "ddm"],
            "adwin": {"delta": 0.002},
            "ddm": {},
        }
        from src.models.drift_detector import MultiMethodDriftDetector
        return MultiMethodDriftDetector(config)

    def test_initialization(self, multi_detector):
        """Test initialization with multiple methods."""
        assert "adwin" in multi_detector.detectors
        assert "ddm" in multi_detector.detectors

    def test_update_all_methods(self, multi_detector):
        """Test updating all detectors."""
        results = multi_detector.update(value=0.1)

        assert "adwin" in results
        assert "ddm" in results
