"""
Tests for anomaly detection models.
"""

import pytest
import numpy as np
from src.models import AnomalyDetector, AdaptiveThreshold


class TestAdaptiveThreshold:
    """Tests for adaptive thresholding."""

    def test_initialization(self):
        """Test threshold initialization."""
        threshold = AdaptiveThreshold()
        assert threshold.current_threshold == 0.5

    def test_update_threshold(self):
        """Test threshold updates with new scores."""
        threshold = AdaptiveThreshold(window_size=100)

        # Add normal scores
        normal_scores = [0.1, 0.2, 0.15, 0.3, 0.25] * 20
        new_threshold = threshold.update_threshold(normal_scores)

        assert new_threshold is not None
        assert 0 <= new_threshold <= 1

    def test_anomaly_detection(self):
        """Test anomaly detection logic."""
        threshold = AdaptiveThreshold()
        threshold.current_threshold = 0.7

        assert threshold.is_anomaly(0.8) == True
        assert threshold.is_anomaly(0.5) == False


class TestAnomalyDetector:
    """Tests for AnomalyDetector."""

    @pytest.fixture
    def detector(self):
        """Create a detector instance."""
        config = {
            "type": "isolation_forest",
            "isolation_forest": {
                "contamination": 0.1,
                "n_estimators": 50,
                "random_state": 42,
            },
            "online_learning": {"enabled": False},
            "retraining": {"enabled": False},
            "adaptive_thresholding": {
                "window_size": 100,
                "percentile": 95,
            },
        }
        return AnomalyDetector(config)

    @pytest.fixture
    def sample_data(self):
        """Create sample training data."""
        np.random.seed(42)
        return np.random.randn(1000, 5)

    def test_initialization(self, detector):
        """Test detector initialization."""
        assert detector.model is not None
        assert detector.threshold is not None

    def test_fit(self, detector, sample_data):
        """Test model fitting."""
        detector.fit(sample_data)
        assert hasattr(detector.model, "estimators_")

    def test_predict(self, detector, sample_data):
        """Test prediction."""
        detector.fit(sample_data)

        X_test = sample_data[:10]
        scores, predictions = detector.predict(X_test)

        assert len(scores) == 10
        assert len(predictions) == 10
        assert all(0 <= s <= 1 for s in scores)
        assert all(p in [0, 1] for p in predictions)

    def test_predict_one(self, detector, sample_data):
        """Test single prediction."""
        detector.fit(sample_data)

        x = sample_data[0]
        score, prediction = detector.predict_one(x)

        assert 0 <= score <= 1
        assert prediction in [0, 1]

    def test_anomaly_detection(self, detector, sample_data):
        """Test that anomalies are detected."""
        detector.fit(sample_data)

        # Create obvious anomaly
        anomaly = np.random.randn(5) * 10
        score, prediction = detector.predict_one(anomaly)

        # Should detect as anomaly
        assert prediction == 1
