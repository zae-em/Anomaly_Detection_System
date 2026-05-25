"""
Prometheus metrics collection for monitoring the anomaly detection system.
Tracks performance, drift, and operational metrics.
"""

from prometheus_client import Counter, Gauge, Histogram, start_http_server
from typing import Optional
import time


class MetricsCollector:
    """Centralized metrics collection for the anomaly detection system."""

    def __init__(self, port: Optional[int] = None):
        """
        Initialize metrics collector.

        Args:
            port: Port for Prometheus metrics server (optional)
        """
        # Counters
        self.messages_processed = Counter(
            "messages_processed_total",
            "Total number of messages processed",
            ["sensor_type", "status"]
        )
        self.anomalies_detected = Counter(
            "anomalies_detected_total",
            "Total number of anomalies detected",
            ["sensor_type", "severity"]
        )
        self.drift_detected = Counter(
            "drift_detected_total",
            "Total number of concept drift detections",
            ["method"]
        )
        self.model_retrain_count = Counter(
            "model_retrain_total",
            "Total number of model retrains",
            ["trigger"]
        )
        self.alerts_sent = Counter(
            "alerts_sent_total",
            "Total number of alerts sent",
            ["channel", "severity"]
        )
        self.false_positives = Counter(
            "false_positives_total",
            "Total number of false positives",
            ["sensor_type"]
        )

        # Gauges
        self.current_anomaly_score = Gauge(
            "current_anomaly_score",
            "Current anomaly score",
            ["sensor_type"]
        )
        self.drift_probability = Gauge(
            "drift_probability",
            "Current concept drift probability",
            ["method"]
        )
        self.model_accuracy = Gauge(
            "model_accuracy",
            "Current model accuracy",
            ["model_type"]
        )
        self.false_positive_rate = Gauge(
            "false_positive_rate",
            "Current false positive rate",
            ["sensor_type"]
        )
        self.lag_metrics = Gauge(
            "consumer_lag",
            "Kafka consumer lag",
            ["topic", "partition"]
        )
        self.queue_size = Gauge(
            "processing_queue_size",
            "Current size of processing queue",
            ["queue_type"]
        )

        # Histograms
        self.processing_time = Histogram(
            "message_processing_time_seconds",
            "Time spent processing messages",
            ["operation"],
            buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0]
        )
        self.model_inference_time = Histogram(
            "model_inference_time_seconds",
            "Time spent on model inference",
            ["model_type"],
            buckets=[0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025]
        )
        self.drift_detection_time = Histogram(
            "drift_detection_time_seconds",
            "Time spent on drift detection",
            ["method"],
            buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1]
        )

        self._port = port
        self._started = False

    def start_server(self, port: Optional[int] = None) -> None:
        """
        Start the Prometheus HTTP server.

        Args:
            port: Port to listen on (overrides initialization port)
        """
        if self._started:
            return

        server_port = port or self._port or 9091
        start_http_server(server_port)
        self._started = True

    def record_message_processed(
        self,
        sensor_type: str,
        status: str = "success"
    ) -> None:
        """Record a processed message."""
        self.messages_processed.labels(sensor_type=sensor_type, status=status).inc()

    def record_anomaly(
        self,
        sensor_type: str,
        severity: str,
        score: float
    ) -> None:
        """Record an anomaly detection."""
        self.anomalies_detected.labels(sensor_type=sensor_type, severity=severity).inc()
        self.current_anomaly_score.labels(sensor_type=sensor_type).set(score)

    def record_drift(self, method: str, probability: float) -> None:
        """Record a concept drift detection."""
        self.drift_detected.labels(method=method).inc()
        self.drift_probability.labels(method=method).set(probability)

    def record_model_retrain(self, trigger: str) -> None:
        """Record a model retraining event."""
        self.model_retrain_count.labels(trigger=trigger).inc()

    def record_alert(self, channel: str, severity: str) -> None:
        """Record an alert being sent."""
        self.alerts_sent.labels(channel=channel, severity=severity).inc()

    def record_false_positive(self, sensor_type: str) -> None:
        """Record a false positive."""
        self.false_positives.labels(sensor_type=sensor_type).inc()

    def update_processing_time(self, operation: str, duration: float) -> None:
        """Update processing time metrics."""
        self.processing_time.labels(operation=operation).observe(duration)

    def update_model_accuracy(self, model_type: str, accuracy: float) -> None:
        """Update model accuracy gauge."""
        self.model_accuracy.labels(model_type=model_type).set(accuracy)

    def update_false_positive_rate(self, sensor_type: str, rate: float) -> None:
        """Update false positive rate gauge."""
        self.false_positive_rate.labels(sensor_type=sensor_type).set(rate)

    def update_consumer_lag(self, topic: str, partition: int, lag: int) -> None:
        """Update consumer lag metrics."""
        self.lag_metrics.labels(topic=topic, partition=str(partition)).set(lag)

    def update_queue_size(self, queue_type: str, size: int) -> None:
        """Update queue size gauge."""
        self.queue_size.labels(queue_type=queue_type).set(size)

    class ProcessingTimer:
        """Context manager for timing operations."""

        def __init__(self, collector: "MetricsCollector", operation: str):
            self.collector = collector
            self.operation = operation
            self.start_time = None

        def __enter__(self):
            self.start_time = time.time()
            return self

        def __exit__(self, exc_type, exc_val, exc_tb):
            duration = time.time() - self.start_time
            self.collector.update_processing_time(self.operation, duration)

    def timer(self, operation: str) -> ProcessingTimer:
        """Create a timer context manager for an operation."""
        return self.ProcessingTimer(self, operation)


# Global metrics collector instance
_collector: Optional[MetricsCollector] = None


def get_metrics() -> MetricsCollector:
    """Get the global metrics collector instance."""
    global _collector
    if _collector is None:
        _collector = MetricsCollector()
    return _collector
