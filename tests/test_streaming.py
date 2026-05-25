"""
Tests for streaming components.
"""

import pytest
import json
from unittest.mock import Mock, patch
from src.streaming.data_producer import DataProducer, SensorReading
from src.streaming.kafka_consumer import AnomalyDetectionConsumer


class TestSensorReading:
    """Tests for SensorReading dataclass."""

    def test_creation(self):
        """Test creating a sensor reading."""
        reading = SensorReading(
            timestamp="2024-01-01T00:00:00",
            sensor_id="temp_1",
            sensor_type="temperature",
            value=25.5,
            unit="C",
            is_anomaly=False,
            anomaly_score=0.1,
            metadata={},
        )

        assert reading.sensor_type == "temperature"
        assert reading.value == 25.5

    def test_to_dict(self):
        """Test converting to dictionary."""
        reading = SensorReading(
            timestamp="2024-01-01T00:00:00",
            sensor_id="temp_1",
            sensor_type="temperature",
            value=25.5,
            unit="C",
            is_anomaly=False,
            anomaly_score=0.1,
            metadata={},
        )

        data = reading.to_dict()
        assert isinstance(data, dict)
        assert "sensor_id" in data

    def test_to_json(self):
        """Test JSON serialization."""
        reading = SensorReading(
            timestamp="2024-01-01T00:00:00",
            sensor_id="temp_1",
            sensor_type="temperature",
            value=25.5,
            unit="C",
            is_anomaly=False,
            anomaly_score=0.1,
            metadata={},
        )

        json_str = reading.to_json()
        parsed = json.loads(json_str)

        assert parsed["sensor_id"] == "temp_1"
        assert parsed["value"] == 25.5


class TestDataProducer:
    """Tests for DataProducer."""

    @pytest.fixture
    def producer(self):
        """Create a producer instance."""
        with patch("src.streaming.data_producer.Producer"):
            return DataProducer()

    def test_initialization(self, producer):
        """Test producer initialization."""
        assert producer is not None
        assert producer.topics is not None

    def test_generate_sensor_reading(self, producer):
        """Test sensor reading generation."""
        reading = producer.generate_sensor_reading("temperature")

        assert isinstance(reading, SensorReading)
        assert reading.sensor_type == "temperature"
        assert isinstance(reading.value, (int, float))


@pytest.mark.integration
class TestAnomalyDetectionConsumer:
    """Integration tests for consumer (requires Kafka)."""

    @pytest.fixture
    def mock_model(self):
        """Create a mock model."""
        model = Mock()
        model.predict_one = Mock(return_value=(0.8, 1))
        model.threshold = Mock()
        model.threshold.current_threshold = 0.5
        return model

    @pytest.fixture
    def mock_drift_detector(self):
        """Create a mock drift detector."""
        detector = Mock()
        detector.update = Mock(return_value=Mock(detected=False, warning=False))
        return detector

    @pytest.fixture
    def consumer(self, mock_model, mock_drift_detector):
        """Create a consumer instance."""
        with patch("src.streaming.kafka_consumer.Consumer"):
            return AnomalyDetectionConsumer(
                model=mock_model,
                drift_detector=mock_drift_detector
            )

    def test_extract_features(self, consumer):
        """Test feature extraction."""
        message = {
            "timestamp": "2024-01-01T00:00:00",
            "sensor_type": "temperature",
            "sensor_id": "temp_1",
            "value": 25.5,
        }

        features = consumer.extract_features(message)

        assert isinstance(features, np.ndarray)
        assert len(features) > 0

    def test_process_message(self, consumer):
        """Test message processing."""
        message = {
            "timestamp": "2024-01-01T00:00:00",
            "sensor_type": "temperature",
            "sensor_id": "temp_1",
            "value": 25.5,
        }

        result = consumer.process_message(message)

        assert result is not None
        assert result.sensor_type == "temperature"
        assert result.is_anomaly == True  # Mock returns anomaly
