"""
Standalone script to run the data producer.
Generates simulated time-series data and publishes to Kafka.
"""

import sys
import argparse
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent))

from src.streaming import DataProducer
from src.utils.logger import setup_logger, get_logger


def main() -> int:
    """Run the data producer."""
    parser = argparse.ArgumentParser(description="Anomaly Detection Data Producer")
    parser.add_argument(
        "--duration",
        type=int,
        default=None,
        help="Duration in seconds (None for infinite)"
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=100,
        help="Emission rate in milliseconds"
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=10,
        help="Number of messages per batch"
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
    setup_logger("producer", level=args.log_level)
    logger = get_logger("producer")

    # Create producer
    producer = DataProducer()

    logger.info(f"Starting producer: duration={args.duration}s, rate={args.rate}ms")

    try:
        producer.start(
            duration_seconds=args.duration,
            rate_ms=args.rate
        )
    except KeyboardInterrupt:
        logger.info("Producer stopped by user")
    except Exception as e:
        logger.error(f"Producer error: {e}")
        return 1

    stats = producer.get_statistics()
    logger.info(f"Producer stats: {stats}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
