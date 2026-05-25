"""
Configuration management for the anomaly detection system.
Supports YAML configuration files and environment variable overrides.
"""

import os
import yaml
from pathlib import Path
from typing import Any, Dict, Optional
from dataclasses import dataclass, field


@dataclass
class KafkaConfig:
    """Kafka configuration settings."""

    bootstrap_servers: list[str]
    consumer_group: str
    topics: Dict[str, str]
    consumer: Dict[str, Any]
    producer: Dict[str, Any]

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "KafkaConfig":
        return cls(
            bootstrap_servers=data.get("bootstrap_servers", ["localhost:9092"]),
            consumer_group=data.get("consumer_group", "anomaly-detection-group"),
            topics=data.get("topics", {}),
            consumer=data.get("consumer", {}),
            producer=data.get("producer", {}),
        )


@dataclass
class ModelConfig:
    """ML model configuration settings."""

    type: str
    isolation_forest: Dict[str, Any]
    online_learning: Dict[str, Any]
    retraining: Dict[str, Any]
    feature_window: int = 100
    prediction_threshold: float = 0.5

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ModelConfig":
        return cls(
            type=data.get("type", "isolation_forest"),
            isolation_forest=data.get("isolation_forest", {}),
            online_learning=data.get("online_learning", {}),
            retraining=data.get("retraining", {}),
            feature_window=data.get("feature_window", 100),
            prediction_threshold=data.get("prediction_threshold", 0.5),
        )


@dataclass
class DriftDetectionConfig:
    """Concept drift detection configuration."""

    enabled: bool
    method: str
    adwin: Dict[str, Any]
    ddm: Dict[str, Any]
    alert_threshold: float = 0.7
    recovery_strategy: str = "retrain"

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "DriftDetectionConfig":
        return cls(
            enabled=data.get("enabled", True),
            method=data.get("method", "adwin"),
            adwin=data.get("adwin", {}),
            ddm=data.get("ddm", {}),
            alert_threshold=data.get("alert_threshold", 0.7),
            recovery_strategy=data.get("recovery_strategy", "retrain"),
        )


@dataclass
class AlertConfig:
    """Alert system configuration."""

    enabled: bool
    channels: list[Dict[str, Any]]
    severity_levels: Dict[str, Any]
    rate_limiting: Dict[str, Any]

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "AlertConfig":
        return cls(
            enabled=data.get("enabled", True),
            channels=data.get("channels", []),
            severity_levels=data.get("severity_levels", {}),
            rate_limiting=data.get("rate_limiting", {}),
        )


@dataclass
class MonitoringConfig:
    """Monitoring and metrics configuration."""

    prometheus: Dict[str, Any]
    metrics: list[Dict[str, Any]]

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "MonitoringConfig":
        return cls(
            prometheus=data.get("prometheus", {}),
            metrics=data.get("metrics", []),
        )


@dataclass
class DashboardConfig:
    """Dashboard configuration."""

    enabled: bool
    type: str
    port: int
    refresh_interval_ms: int
    max_data_points: int
    charts: list[Dict[str, Any]]

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "DashboardConfig":
        return cls(
            enabled=data.get("enabled", True),
            type=data.get("type", "streamlit"),
            port=data.get("port", 8501),
            refresh_interval_ms=data.get("refresh_interval_ms", 1000),
            max_data_points=data.get("max_data_points", 10000),
            charts=data.get("charts", []),
        )


@dataclass
class DataProducerConfig:
    """Data producer configuration for simulation."""

    enabled: bool
    topics: list[str]
    sensors: list[Dict[str, Any]]
    emission_rate_ms: int
    batch_size: int

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "DataProducerConfig":
        return cls(
            enabled=data.get("enabled", True),
            topics=data.get("topics", ["sensor-data"]),
            sensors=data.get("sensors", []),
            emission_rate_ms=data.get("emission_rate_ms", 100),
            batch_size=data.get("batch_size", 10),
        )


@dataclass
class Config:
    """Main configuration class containing all settings."""

    app: Dict[str, Any]
    kafka: KafkaConfig
    data_producer: DataProducerConfig
    model: ModelConfig
    drift_detection: DriftDetectionConfig
    anomaly_thresholding: Dict[str, Any]
    alerts: AlertConfig
    monitoring: MonitoringConfig
    dashboard: DashboardConfig
    database: Dict[str, Any]

    @classmethod
    def load(cls, config_path: Optional[Path] = None) -> "Config":
        """
        Load configuration from YAML file and apply environment variable overrides.

        Args:
            config_path: Path to configuration file

        Returns:
            Config instance with all settings
        """
        if config_path is None:
            config_path = Path(__file__).parent.parent.parent / "config" / "config.yml"

        with open(config_path) as f:
            config_data = yaml.safe_load(f)

        # Apply environment variable overrides
        config_data = cls._apply_env_overrides(config_data)

        return cls(
            app=config_data.get("app", {}),
            kafka=KafkaConfig.from_dict(config_data.get("kafka", {})),
            data_producer=DataProducerConfig.from_dict(config_data.get("data_producer", {})),
            model=ModelConfig.from_dict(config_data.get("model", {})),
            drift_detection=DriftDetectionConfig.from_dict(config_data.get("drift_detection", {})),
            anomaly_thresholding=config_data.get("anomaly_thresholding", {}),
            alerts=AlertConfig.from_dict(config_data.get("alerts", {})),
            monitoring=MonitoringConfig.from_dict(config_data.get("monitoring", {})),
            dashboard=DashboardConfig.from_dict(config_data.get("dashboard", {})),
            database=config_data.get("database", {}),
        )

    @staticmethod
    def _apply_env_overrides(config_data: Dict[str, Any]) -> Dict[str, Any]:
        """Apply environment variable overrides to configuration."""
        env_mappings = {
            "KAFKA_BOOTSTRAP_SERVERS": ("kafka", "bootstrap_servers"),
            "KAFKA_CONSUMER_GROUP": ("kafka", "consumer_group"),
            "LOG_LEVEL": ("app", "log_level"),
        }

        for env_var, (section, key) in env_mappings.items():
            value = os.getenv(env_var)
            if value is not None:
                if section not in config_data:
                    config_data[section] = {}
                # Handle list values for bootstrap servers
                if key == "bootstrap_servers":
                    config_data[section][key] = value.split(",")
                else:
                    config_data[section][key] = value

        return config_data


# Global configuration instance
_config: Optional[Config] = None


def get_config() -> Config:
    """Get the global configuration instance."""
    global _config
    if _config is None:
        _config = Config.load()
    return _config


def reload_config() -> Config:
    """Reload the configuration from file."""
    global _config
    _config = Config.load()
    return _config
