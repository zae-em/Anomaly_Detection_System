"""
Kafka data producer for simulating time-series sensor/financial data.
Generates realistic data with seasonality, noise, and occasional anomalies.
"""

import asyncio
import json
import time
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional
from dataclasses import dataclass, asdict
import numpy as np
from confluent_kafka import Producer, KafkaException
from concurrent.futures import ThreadPoolExecutor

from ..utils.logger import get_logger
from ..utils.config import get_config


@dataclass
class SensorReading:
    """Represents a single sensor reading."""
    timestamp: str
    sensor_id: str
    sensor_type: str
    value: float
    unit: str
    is_anomaly: bool
    anomaly_score: float
    metadata: Dict[str, Any]

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())


class SeasonalGenerator:
    """Generate time-series data with seasonality and trends."""

    def __init__(
        self,
        base_value: float,
        seasonal_amplitude: float,
        seasonal_period: int,
        noise_level: float,
        trend_slope: float = 0.0
    ):
        self.base_value = base_value
        self.seasonal_amplitude = seasonal_amplitude
        self.seasonal_period = seasonal_period
        self.noise_level = noise_level
        self.trend_slope = trend_slope
        self.time_step = 0

    def generate(self, anomaly_injection: Optional[float] = None) -> float:
        """
        Generate next value with seasonality and noise.

        Args:
            anomaly_injection: Optional value to inject for anomaly simulation

        Returns:
            Generated value
        """
        # Seasonal component (sine wave)
        seasonal = self.seasonal_amplitude * np.sin(
            2 * np.pi * self.time_step / self.seasonal_period
        )

        # Trend component
        trend = self.trend_slope * self.time_step

        # Random noise
        noise = np.random.normal(0, self.noise_level)

        # Combine components
        value = self.base_value + seasonal + trend + noise

        # Inject anomaly if specified
        if anomaly_injection is not None:
            value = anomaly_injection

        self.time_step += 1
        return value


class DataProducer:
    """
    Kafka producer for generating simulated time-series data.
    Supports multiple sensor types with configurable characteristics.
    """

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        self.config = config or get_config().data_producer
        self.kafka_config = get_config().kafka
        self.logger = get_logger("data_producer")

        # Kafka producer configuration
        producer_config = {
            "bootstrap.servers": ",".join(self.kafka_config.bootstrap_servers),
            "client.id": "anomaly-data-producer",
            "acks": self.kafka_config.producer.get("acks", "all"),
            "retries": self.kafka_config.producer.get("retries", 3),
            "compression.type": self.kafka_config.producer.get("compression_type", "snappy"),
        }

        self.producer = Producer(producer_config)
        self.topics = self.config.topics

        # Initialize sensor generators
        self.sensor_generators: Dict[str, SeasonalGenerator] = {}
        for sensor_config in self.config.sensors:
            name = sensor_config["name"]
            self.sensor_generators[name] = SeasonalGenerator(
                base_value=(sensor_config["min"] + sensor_config["max"]) / 2,
                seasonal_amplitude=sensor_config.get("seasonal_amplitude", 0),
                seasonal_period=sensor_config.get("seasonal_period", 24),
                noise_level=sensor_config.get("noise_level", 1.0),
            )

        # State
        self.running = False
        self.produced_count = 0
        self.error_count = 0

    def delivery_report(self, err, msg) -> None:
        """Kafka delivery callback."""
        if err is not None:
            self.logger.error(f"Message delivery failed: {err}")
            self.error_count += 1
        else:
            self.produced_count += 1

    def generate_sensor_reading(
        self,
        sensor_name: str,
        force_anomaly: bool = False
    ) -> SensorReading:
        """
        Generate a single sensor reading.

        Args:
            sensor_name: Name of the sensor
            force_anomaly: Force an anomaly to be generated

        Returns:
            SensorReading object
        """
        sensor_config = next(
            (s for s in self.config.sensors if s["name"] == sensor_name),
            None
        )

        if sensor_config is None:
            raise ValueError(f"Unknown sensor: {sensor_name}")

        generator = self.sensor_generators[sensor_name]

        # Determine if this should be an anomaly
        anomaly_probability = sensor_config.get("anomaly_probability", 0.01)
        is_anomaly = force_anomaly or (np.random.random() < anomaly_probability)

        # Generate value
        if is_anomaly:
            # Generate extreme anomaly (3-5 sigma from mean)
            mean = (sensor_config["min"] + sensor_config["max"]) / 2
            std = (sensor_config["max"] - sensor_config["min"]) / 6
            anomaly_value = np.random.normal(mean, std * 4)
            anomaly_value = np.clip(anomaly_value, sensor_config["min"], sensor_config["max"])
            value = generator.generate(anomaly_injection=anomaly_value)
            anomaly_score = np.random.uniform(0.7, 1.0)
        else:
            value = generator.generate()
            anomaly_score = np.random.uniform(0.0, 0.3)

        return SensorReading(
            timestamp=datetime.utcnow().isoformat(),
            sensor_id=f"{sensor_name}_{np.random.randint(1, 10)}",
            sensor_type=sensor_name,
            value=round(value, 2),
            unit=sensor_config.get("unit", ""),
            is_anomaly=is_anomaly,
            anomaly_score=round(anomaly_score, 3),
            metadata={
                "location": f"zone_{np.random.randint(1, 6)}",
                "quality": "good" if not is_anomaly else "suspicious",
            }
        )

    def produce_batch(self, batch_size: Optional[int] = None) -> int:
        """
        Produce a batch of sensor readings.

        Args:
            batch_size: Number of readings to produce

        Returns:
            Number of successfully produced messages
        """
        batch_size = batch_size or self.config.batch_size
        topic = self.topics[0]

        for _ in range(batch_size):
            # Random sensor selection
            sensor_name = np.random.choice(list(self.sensor_generators.keys()))

            # Generate reading
            reading = self.generate_sensor_reading(sensor_name)

            # Produce to Kafka
            try:
                self.producer.produce(
                    topic,
                    key=reading.sensor_id.encode(),
                    value=reading.to_json().encode(),
                    callback=self.delivery_report
                )
            except BufferError:
                self.logger.warning("Kafka producer queue full, polling...")
                self.producer.poll(0.1)
                self.producer.produce(
                    topic,
                    key=reading.sensor_id.encode(),
                    value=reading.to_json().encode(),
                    callback=self.delivery_report
                )
            except Exception as e:
                self.logger.error(f"Failed to produce message: {e}")
                self.error_count += 1

        # Poll for delivery reports
        self.producer.poll(0)

        return batch_size

    def start(
        self,
        duration_seconds: Optional[int] = None,
        rate_ms: Optional[int] = None
    ) -> None:
        """
        Start producing data continuously.

        Args:
            duration_seconds: How long to run (None for infinite)
            rate_ms: Emission rate in milliseconds
        """
        self.running = True
        rate_ms = rate_ms or self.config.emission_rate_ms
        interval = rate_ms / 1000.0

        self.logger.info(f"Starting data producer at {rate_ms}ms intervals")
        start_time = time.time()

        try:
            while self.running:
                if duration_seconds and (time.time() - start_time) >= duration_seconds:
                    break

                self.produce_batch()
                time.sleep(interval)

        except KeyboardInterrupt:
            self.logger.info("Producer stopped by user")
        except Exception as e:
            self.logger.error(f"Producer error: {e}")
        finally:
            self.stop()

    def stop(self) -> None:
        """Stop the producer and flush messages."""
        self.running = False
        self.logger.info(f"Flusing producer. Produced: {self.produced_count}, Errors: {self.error_count}")

        # Flush pending messages
        remaining = self.producer.flush(timeout=10)
        if remaining > 0:
            self.logger.warning(f"{remaining} messages were not delivered")

    def get_statistics(self) -> Dict[str, Any]:
        """Get producer statistics."""
        return {
            "produced_count": self.produced_count,
            "error_count": self.error_count,
            "running": self.running,
            "topics": self.topics,
        }


class AsyncDataProducer:
    """Async version of the data producer for better integration."""

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        self.producer = DataProducer(config)
        self.executor = ThreadPoolExecutor(max_workers=2)

    async def produce_async(self, batch_size: int = 1) -> int:
        """Produce messages asynchronously."""
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(
            self.executor,
            self.producer.produce_batch,
            batch_size
        )

    async def start_async(
        self,
        duration_seconds: Optional[int] = None,
        rate_ms: int = 100
    ) -> None:
        """Start producing asynchronously."""
        self.producer.running = True
        interval = rate_ms / 1000.0

        try:
            while self.producer.running:
                if duration_seconds:
                    duration_seconds -= interval
                    if duration_seconds <= 0:
                        break

                await self.produce_async()
                await asyncio.sleep(interval)

        except Exception as e:
            self.producer.logger.error(f"Async producer error: {e}")
        finally:
            self.producer.stop()


def create_producer() -> DataProducer:
    """Factory function to create a configured data producer."""
    return DataProducer()
