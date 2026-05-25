"""
Standalone script to run the anomaly detection consumer.
Processes streaming data from Kafka and detects anomalies.
"""

import sys
import argparse
from pathlib import Path
import numpy as np

# Add src to path
sys.path.insert(0, str(Path(__file__).parent))

from src.models import AnomalyDetector, DriftDetector
from src.streaming import AnomalyDetectionConsumer
from src.api import get_alert_manager
from src.utils.logger import setup_logger, get_logger
from src.utils.config import get_config


def train_initial_model(detector: AnomalyDetector, n_samples: int = 1000) -> None:
    """Train the initial model with synthetic normal data."""
    logger = get_logger("consumer")

    logger.info(f"Training initial model with {n_samples} samples...")

    # Generate normal training data
    n_features = 10
    X_train = np.random.randn(n_samples, n_features)

    # Fit model
    detector.fit(X_train)

    logger.info("Initial model training completed")


def main() -> int:
    """Run the anomaly detection consumer."""
    parser = argparse.ArgumentParser(description="Anomaly Detection Consumer")
    parser.add_argument(
        "--no-retrain",
        action="store_true",
        help="Disable automatic model retraining"
    )
    parser.add_argument(
        "--initial-training",
        type=int,
        default=1000,
        help="Number of samples for initial training"
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging level"
    )

    args = parser.parse_args()

    # Setup logging
    setup_logger("consumer", level=args.log_level)
    logger = get_logger("consumer")

    # Load configuration
    config = get_config()

    # Initialize models
    logger.info("Initializing models...")

    model_config = config.model.__dict__.copy()
    drift_config = config.drift_detection.__dict__.copy()

    if args.no_retrain:
        model_config["retraining"] = {"enabled": False}

    anomaly_detector = AnomalyDetector(model_config)
    drift_detector = DriftDetector(drift_config)

    # Train initial model
    train_initial_model(anomaly_detector, args.initial_training)

    # Create consumer
    consumer = AnomalyDetectionConsumer(
        model=anomaly_detector,
        drift_detector=drift_detector
    )

    # Add alert callback
    alert_manager = get_alert_manager()

    def on_anomaly(result):
        """Handle anomaly detection."""
        import asyncio
        try:
            loop = asyncio.get_event_loop()
        except RuntimeError:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)

        if result.is_anomaly:
            loop.run_until_complete(alert_manager.send_alert(result))

    consumer.add_anomaly_callback(on_anomaly)

    # Start consumer
    logger.info("Starting consumer...")
    logger.info(f"Subscribed to topic: {config.kafka.topics['input']}")

    try:
        consumer.start()
    except KeyboardInterrupt:
        logger.info("Consumer stopped by user")
    except Exception as e:
        logger.error(f"Consumer error: {e}")
        return 1

    # Print statistics
    stats = consumer.get_statistics()
    logger.info(f"Consumer stats: {stats}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
