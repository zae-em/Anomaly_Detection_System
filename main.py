"""
Main entry point for the Anomaly Detection System.
Orchestrates the producer, consumer, and alerting components.
"""

import asyncio
import signal
import sys
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import argparse

from src.utils.logger import setup_logger, get_logger
from src.utils.config import get_config
from src.utils.metrics import get_metrics
from src.models import AnomalyDetector, DriftDetector
from src.streaming import DataProducer, AnomalyDetectionConsumer
from src.api import get_alert_manager


class AnomalyDetectionSystem:
    """
    Main system orchestrator for real-time anomaly detection.
    Coordinates data production, consumption, model inference, and alerting.
    """

    def __init__(self):
        self.config = get_config()
        self.logger = setup_logger("main_system")
        self.metrics = get_metrics()

        # Initialize components
        self.producer = None
        self.consumer = None
        self.alert_manager = get_alert_manager()

        # Model initialization
        self._initialize_models()

        # State
        self.running = False
        self._shutdown_event = asyncio.Event()

        # Setup signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _initialize_models(self) -> None:
        """Initialize ML models."""
        self.logger.info("Initializing ML models...")

        # Create anomaly detector
        self.anomaly_detector = AnomalyDetector(
            self.config.model.__dict__
        )

        # Create drift detector
        self.drift_detector = DriftDetector(
            self.config.drift_detection.__dict__
        )

        self.logger.info("Models initialized successfully")

    def _signal_handler(self, signum, frame) -> None:
        """Handle shutdown signals."""
        self.logger.info(f"Received signal {signum}, initiating shutdown...")
        self._shutdown_event.set()

    async def _run_producer(self) -> None:
        """Run the data producer in the background."""
        if not self.config.data_producer.enabled:
            self.logger.info("Data producer disabled in configuration")
            return

        self.logger.info("Starting data producer...")

        try:
            loop = asyncio.get_event_loop()
            with ThreadPoolExecutor() as executor:
                await loop.run_in_executor(
                    executor,
                    self._run_producer_sync
                )
        except Exception as e:
            self.logger.error(f"Producer error: {e}")
        finally:
            self._shutdown_event.set()

    def _run_producer_sync(self) -> None:
        """Synchronous producer runner."""
        self.producer = DataProducer()
        self.producer.start(
            duration_seconds=None,  # Run indefinitely
            rate_ms=self.config.data_producer.emission_rate_ms
        )

    async def _run_consumer(self) -> None:
        """Run the anomaly detection consumer."""
        self.logger.info("Starting anomaly detection consumer...")

        try:
            loop = asyncio.get_event_loop()
            with ThreadPoolExecutor() as executor:
                await loop.run_in_executor(
                    executor,
                    self._run_consumer_sync
                )
        except Exception as e:
            self.logger.error(f"Consumer error: {e}")
        finally:
            self._shutdown_event.set()

    def _run_consumer_sync(self) -> None:
        """Synchronous consumer runner."""
        # Create consumer with models
        self.consumer = AnomalyDetectionConsumer(
            model=self.anomaly_detector,
            drift_detector=self.drift_detector
        )

        # Add alert callback
        async def alert_callback(result):
            """Callback to send alerts on anomaly detection."""
            if result.is_anomaly:
                await self.alert_manager.send_alert(result)

        # Register callbacks (note: these need async handling in production)
        self.consumer.add_anomaly_callback(
            lambda r: asyncio.create_task(alert_callback(r))
        )

        # Start consumer
        self.consumer.start()

    async def run(self, components: list[str] = None) -> None:
        """
        Run the anomaly detection system.

        Args:
            components: List of components to run ['producer', 'consumer', 'all']
        """
        if components is None:
            components = ["all"]

        self.running = True

        # Start metrics server
        self.logger.info("Starting metrics server on port 9091")
        self.metrics.start_server(port=9091)

        # Create tasks
        tasks = []

        if "all" in components or "producer" in components:
            tasks.append(asyncio.create_task(self._run_producer()))

        if "all" in components or "consumer" in components:
            tasks.append(asyncio.create_task(self._run_consumer()))

        if not tasks:
            self.logger.error("No components specified to run")
            return

        self.logger.info("System started successfully")
        self.logger.info(f"Running components: {components}")

        # Wait for shutdown or completion
        try:
            await asyncio.gather(*tasks, return_exceptions=True)
        except Exception as e:
            self.logger.error(f"System error: {e}")
        finally:
            await self.shutdown()

    async def shutdown(self) -> None:
        """Gracefully shutdown the system."""
        self.logger.info("Shutting down system...")

        self.running = False

        # Stop producer
        if self.producer:
            self.producer.stop()

        # Stop consumer
        if self.consumer:
            self.consumer.stop()

        self.logger.info("System shutdown complete")


def parse_arguments() -> argparse.Namespace:
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="Real-time Anomaly Detection System"
    )

    parser.add_argument(
        "--components",
        type=str,
        default="all",
        choices=["producer", "consumer", "all"],
        help="Which components to run"
    )

    parser.add_argument(
        "--config",
        type=Path,
        default=None,
        help="Path to configuration file"
    )

    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
        help="Logging level"
    )

    return parser.parse_args()


async def main_async() -> int:
    """Async main entry point."""
    args = parse_arguments()

    # Override config path if provided
    if args.config:
        import yaml
        with open(args.config) as f:
            config_data = yaml.safe_load(f)
        # Config will be loaded in get_config()

    # Create and run system
    system = AnomalyDetectionSystem()
    await system.run(components=args.components.split(","))

    return 0


def main() -> int:
    """Main entry point."""
    try:
        return asyncio.run(main_async())
    except KeyboardInterrupt:
        print("\nShutdown requested by user")
        return 0
    except Exception as e:
        print(f"Fatal error: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
