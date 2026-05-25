"""
Kafka consumer for processing streaming data and detecting anomalies.
Handles message consumption, model inference, and alert generation.
"""

import asyncio
import json
from datetime import datetime, timedelta
from typing import Dict, Any, Optional, Callable
from dataclasses import dataclass
import numpy as np
from concurrent.futures import ThreadPoolExecutor
from confluent_kafka import Consumer, KafkaException, TopicPartition
import threading
import queue

from ..utils.logger import get_logger
from ..utils.config import get_config
from ..utils.metrics import get_metrics
from ..models.anomaly_detector import AnomalyDetector
from ..models.drift_detector import DriftDetector


@dataclass
class AnomalyResult:
    """Result of anomaly detection on a single data point."""
    timestamp: str
    sensor_type: str
    sensor_id: str
    value: float
    anomaly_score: float
    prediction: int
    is_anomaly: bool
    threshold_used: float
    processing_time_ms: float


@dataclass
class ProcessingMetrics:
    """Metrics for monitoring consumer performance."""
    messages_processed: int = 0
    anomalies_detected: int = 0
    total_processing_time_ms: float = 0.0
    last_update: Optional[datetime] = None


class AnomalyDetectionConsumer:
    """
    Kafka consumer that processes streaming data and detects anomalies.
    Integrates with ML models and drift detection for real-time analysis.
    """

    def __init__(
        self,
        model: AnomalyDetector,
        drift_detector: DriftDetector,
        config: Optional[Dict[str, Any]] = None
    ):
        self.config = config or get_config()
        self.kafka_config = self.config.kafka
        self.model_config = self.config.model
        self.logger = get_logger("anomaly_consumer")
        self.metrics = get_metrics()

        # Initialize models
        self.model = model
        self.drift_detector = drift_detector

        # Kafka consumer setup
        consumer_config = {
            "bootstrap.servers": ",".join(self.kafka_config.bootstrap_servers),
            "group.id": self.kafka_config.consumer_group,
            "auto.offset.reset": self.kafka_config.consumer.get("auto_offset_reset", "latest"),
            "enable.auto.commit": self.kafka_config.consumer.get("enable_auto_commit", True),
            "session.timeout.ms": self.kafka_config.consumer.get("session_timeout_ms", 30000),
            "heartbeat.interval.ms": self.kafka_config.consumer.get("heartbeat_interval_ms", 3000),
            "max.poll.records": self.kafka_config.consumer.get("max_poll_records", 500),
            "max.poll.interval.ms": self.kafka_config.consumer.get("max_poll_interval_ms", 300000),
        }

        self.consumer = Consumer(consumer_config)
        self.input_topic = self.kafka_config.topics["input"]
        self.anomaly_topic = self.kafka_config.topics.get("anomalies", "anomalies-detected")

        # State
        self.running = False
        self.metrics = ProcessingMetrics()
        self._result_callback: Optional[Callable[[AnomalyResult], None]] = None
        self._anomaly_callbacks: list[Callable[[AnomalyResult], None]] = []

        # Feature extraction state
        self.feature_windows: Dict[str, list] = {}
        self.feature_window_size = self.model_config.feature_window

        # Threading for async processing
        self.executor = ThreadPoolExecutor(max_workers=4)
        self.result_queue: queue.Queue = queue.Queue(maxsize=1000)

    def set_result_callback(self, callback: Callable[[AnomalyResult], None]) -> None:
        """Set callback for processing results."""
        self._result_callback = callback

    def add_anomaly_callback(self, callback: Callable[[AnomalyResult], None]) -> None:
        """Add callback for anomaly detection events."""
        self._anomaly_callbacks.append(callback)

    def subscribe(self) -> None:
        """Subscribe to the input topic."""
        self.consumer.subscribe([self.input_topic])
        self.logger.info(f"Subscribed to topic: {self.input_topic}")

    def extract_features(
        self,
        reading: Dict[str, Any],
        historical_window: Optional[list] = None
    ) -> np.ndarray:
        """
        Extract features from a sensor reading.

        Args:
            reading: Raw sensor reading
            historical_window: Recent values for feature engineering

        Returns:
            Feature vector
        """
        sensor_type = reading["sensor_type"]
        value = reading["value"]

        # Initialize feature window for this sensor type
        if sensor_type not in self.feature_windows:
            self.feature_windows[sensor_type] = []

        # Add current value to window
        self.feature_windows[sensor_type].append(value)

        # Keep window bounded
        if len(self.feature_windows[sensor_type]) > self.feature_window_size:
            self.feature_windows[sensor_type].pop(0)

        window = self.feature_windows[sensor_type]

        # Extract statistical features
        features = [
            value,  # Current value
            np.mean(window) if window else value,  # Rolling mean
            np.std(window) if len(window) > 1 else 0,  # Rolling std
            np.min(window) if window else value,  # Rolling min
            np.max(window) if window else value,  # Rolling max
            len(window),  # Window size
            (value - np.mean(window)) / (np.std(window) + 1e-8) if len(window) > 1 else 0,  # Z-score
        ]

        # Add time-based features
        try:
            ts = datetime.fromisoformat(reading["timestamp"].replace("Z", "+00:00"))
            features.extend([
                ts.hour,
                ts.day_of_week if hasattr(ts, "day_of_week") else ts.weekday(),
                ts.minute,
            ])
        except:
            features.extend([0, 0, 0])

        return np.array(features)

    def process_message(
        self,
        message: Dict[str, Any]
    ) -> Optional[AnomalyResult]:
        """
        Process a single message and detect anomalies.

        Args:
            message: Raw sensor reading message

        Returns:
            AnomalyResult if processing successful
        """
        start_time = datetime.utcnow()

        try:
            # Extract features
            features = self.extract_features(message)

            # Get prediction from model
            anomaly_score, prediction = self.model.predict_one(features)
            threshold = self.model.threshold.current_threshold

            # Create result
            result = AnomalyResult(
                timestamp=message["timestamp"],
                sensor_type=message["sensor_type"],
                sensor_id=message["sensor_id"],
                value=message["value"],
                anomaly_score=round(anomaly_score, 4),
                prediction=prediction,
                is_anomaly=bool(prediction == 1),
                threshold_used=round(threshold, 4),
                processing_time_ms=(
                    datetime.utcnow() - start_time
                ).total_seconds() * 1000
            )

            # Update drift detector with prediction error
            # For unsupervised, we use the anomaly score as error signal
            drift_result = self.drift_detector.update(
                value=anomaly_score,
                prediction=prediction,
                actual=message.get("is_anomaly", 0) if "is_anomaly" in message else None
            )

            # Update metrics
            self.metrics.messages_processed += 1
            self.metrics.total_processing_time_ms += result.processing_time_ms
            self.metrics.last_update = start_time

            get_metrics().record_message_processed(
                sensor_type=result.sensor_type,
                status="success"
            )

            # Handle anomaly detection
            if result.is_anomaly:
                self.metrics.anomalies_detected += 1

                severity = self._calculate_severity(anomaly_score)
                get_metrics().record_anomaly(
                    sensor_type=result.sensor_type,
                    severity=severity,
                    score=anomaly_score
                )

                # Trigger callbacks
                for callback in self._anomaly_callbacks:
                    try:
                        callback(result)
                    except Exception as e:
                        self.logger.error(f"Anomaly callback error: {e}")

            # Trigger result callback
            if self._result_callback:
                try:
                    self._result_callback(result)
                except Exception as e:
                    self.logger.error(f"Result callback error: {e}")

            # Check for drift and trigger retraining
            if drift_result.detected:
                self.logger.warning(f"Concept drift detected: {drift_result}")
                if self.drift_detector.is_retraining_needed():
                    self._schedule_retraining()

            return result

        except Exception as e:
            self.logger.error(f"Error processing message: {e}")
            get_metrics().record_message_processed(
                sensor_type=message.get("sensor_type", "unknown"),
                status="error"
            )
            return None

    def _calculate_severity(self, anomaly_score: float) -> str:
        """Calculate severity level based on anomaly score."""
        threshold_config = self.config.anomaly_thresholding.get("adaptive", {})
        min_threshold = threshold_config.get("min_threshold", 0.3)
        max_threshold = threshold_config.get("max_threshold", 0.9)

        if anomaly_score < min_threshold + 0.2:
            return "low"
        elif anomaly_score < max_threshold - 0.1:
            return "medium"
        else:
            return "high"

    def _schedule_retraining(self) -> None:
        """Schedule model retraining in background."""
        def retrain_worker():
            self.logger.info("Starting background model retraining...")
            try:
                self.model.retrain()
                self.drift_detector.reset()
            except Exception as e:
                self.logger.error(f"Retraining failed: {e}")

        thread = threading.Thread(target=retrain_worker, daemon=True)
        thread.start()

    def process_batch(
        self,
        max_messages: int = 100,
        timeout_seconds: float = 1.0
    ) -> list[AnomalyResult]:
        """
        Process a batch of messages.

        Args:
            max_messages: Maximum messages to process
            timeout_seconds: Poll timeout

        Returns:
            List of processing results
        """
        results = []
        start_batch = datetime.utcnow()

        try:
            # Poll for messages
            messages = self.consumer.consume(
                num_messages=max_messages,
                timeout=timeout_seconds
            )

            if not messages:
                return results

            for msg in messages:
                if msg is None:
                    continue

                if msg.error():
                    self.logger.error(f"Consumer error: {msg.error()}")
                    continue

                # Parse message
                try:
                    message = json.loads(msg.value().decode("utf-8"))
                except json.JSONDecodeError as e:
                    self.logger.error(f"Failed to parse message: {e}")
                    continue

                # Process message
                result = self.process_message(message)
                if result:
                    results.append(result)

        except KafkaException as e:
            self.logger.error(f"Kafka exception: {e}")

        return results

    def start(self) -> None:
        """Start the consumer loop."""
        self.running = True
        self.subscribe()

        self.logger.info("Starting anomaly detection consumer")

        try:
            while self.running:
                results = self.process_batch()

                # Log progress periodically
                if self.metrics.messages_processed % 1000 == 0 and self.metrics.messages_processed > 0:
                    avg_time = self.metrics.total_processing_time_ms / self.metrics.messages_processed
                    self.logger.info(
                        f"Processed {self.metrics.messages_processed} messages, "
                        f"detected {self.metrics.anomalies_detected} anomalies, "
                        f"avg processing time: {avg_time:.2f}ms"
                    )

        except KeyboardInterrupt:
            self.logger.info("Consumer stopped by user")
        except Exception as e:
            self.logger.error(f"Consumer error: {e}")
        finally:
            self.stop()

    def stop(self) -> None:
        """Stop the consumer and clean up resources."""
        self.running = False
        self.consumer.close()
        self.executor.shutdown(wait=True)
        self.logger.info("Consumer stopped")

    def get_consumer_lag(self) -> Dict[str, int]:
        """Get current consumer lag for monitoring."""
        try:
            topics = self.consumer.list_topics(
                topic=self.input_topic
            ).topics

            lag_info = {}
            for topic, metadata in topics.items():
                for partition in metadata.partitions:
                    tp = TopicPartition(topic, partition)
                    committed = self.consumer.committed([tp])[0]
                    if committed and committed.offset is not None:
                        low_watermark = self.consumer.get_watermark_offsets(tp)[0]
                        lag = low_watermark - committed.offset
                        lag_info[f"{topic}_{partition}"] = lag

            return lag_info

        except Exception as e:
            self.logger.error(f"Failed to get consumer lag: {e}")
            return {}

    def get_statistics(self) -> Dict[str, Any]:
        """Get consumer statistics."""
        return {
            "messages_processed": self.metrics.messages_processed,
            "anomalies_detected": self.metrics.anomalies_detected,
            "average_processing_time_ms": (
                self.metrics.total_processing_time_ms / self.metrics.messages_processed
                if self.metrics.messages_processed > 0 else 0
            ),
            "last_update": self.metrics.last_update.isoformat() if self.metrics.last_update else None,
            "consumer_lag": self.get_consumer_lag(),
            "drift_detector_stats": self.drift_detector.get_statistics(),
        }


def create_consumer(
    model: AnomalyDetector,
    drift_detector: DriftDetector
) -> AnomalyDetectionConsumer:
    """Factory function to create a configured consumer."""
    return AnomalyDetectionConsumer(model, drift_detector)
