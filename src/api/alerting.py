"""
Alert system for notifying detected anomalies.
Supports multiple channels: email, webhook, and log-based alerts.
Includes rate limiting and severity-based handling.
"""

import smtplib
import asyncio
import json
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from dataclasses import dataclass, field
from collections import deque
import aiohttp
import hashlib

from ..utils.logger import get_logger
from ..utils.config import get_config
from ..utils.metrics import get_metrics
from ..streaming.kafka_consumer import AnomalyResult


@dataclass
class Alert:
    """Represents an alert event."""
    id: str
    timestamp: datetime
    anomaly: AnomalyResult
    severity: str
    channel: str
    sent: bool = False
    error: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "timestamp": self.timestamp.isoformat(),
            "anomaly": {
                "sensor_type": self.anomaly.sensor_type,
                "sensor_id": self.anomaly.sensor_id,
                "value": self.anomaly.value,
                "anomaly_score": self.anomaly.anomaly_score,
                "threshold": self.anomaly.threshold_used,
            },
            "severity": self.severity,
            "channel": self.channel,
            "sent": self.sent,
            "error": self.error,
        }


class RateLimiter:
    """Rate limiting for alert delivery."""

    def __init__(
        self,
        max_alerts_per_hour: int = 100,
        burst_size: int = 10
    ):
        self.max_per_hour = max_alerts_per_hour
        self.burst_size = burst_size
        self.alert_history: deque = deque(maxlen=max_alerts_per_hour * 2)
        self.burst_tokens = burst_size
        self.last_refill = datetime.utcnow()

    def _refill_tokens(self) -> None:
        """Refill burst tokens based on elapsed time."""
        now = datetime.utcnow()
        elapsed = (now - self.last_refill).total_seconds()

        # Refill rate: burst_size per hour
        tokens_to_add = int(elapsed * self.burst_size / 3600)
        self.burst_tokens = min(self.burst_size, self.burst_tokens + tokens_to_add)
        self.last_refill = now

    def is_allowed(self) -> bool:
        """Check if an alert is allowed under rate limits."""
        self._refill_tokens()

        # Check burst limit
        if self.burst_tokens <= 0:
            return False

        # Check hourly limit
        hour_ago = datetime.utcnow() - timedelta(hours=1)
        recent_count = sum(
            1 for t in self.alert_history
            if t > hour_ago
        )

        if recent_count >= self.max_per_hour:
            return False

        # Consume a token
        self.burst_tokens -= 1
        self.alert_history.append(datetime.utcnow())
        return True


class AlertChannel:
    """Base class for alert delivery channels."""

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.enabled = config.get("enabled", True)
        self.logger = get_logger(f"alert_{self.__class__.__name__}")

    async def send(self, alert: Alert) -> bool:
        """Send an alert. Override in subclasses."""
        raise NotImplementedError


class LogAlertChannel(AlertChannel):
    """Log-based alert channel."""

    async def send(self, alert: Alert) -> bool:
        try:
            log_level = self.config.get("level", "INFO").upper()
            log_method = getattr(self.logger, log_level.lower(), self.logger.info)

            log_method(
                f"Alert [{alert.id}]: {alert.severity.upper()} - "
                f"Sensor {alert.anomaly.sensor_type}:{alert.anomaly.sensor_id} "
                f"Value: {alert.anomaly.value} "
                f"Score: {alert.anomaly.anomaly_score:.3f}"
            )
            return True
        except Exception as e:
            self.logger.error(f"Log alert failed: {e}")
            return False


class EmailAlertChannel(AlertChannel):
    """Email alert channel with SMTP."""

    def __init__(self, config: Dict[str, Any]):
        super().__init__(config)
        self.smtp_server = config.get("smtp_server", "smtp.gmail.com")
        self.smtp_port = config.get("smtp_port", 587)
        self.sender_email = config.get("sender_email", "")
        self.sender_password = config.get("sender_password", "")
        self.recipients = config.get("recipients", [])

        # Cooldown tracking per sensor
        self._cooldowns: Dict[str, datetime] = {}
        self._cooldown_minutes = {
            "low": 30,
            "medium": 15,
            "high": 5,
        }

    async def send(self, alert: Alert) -> bool:
        if not self.enabled or not self.recipients:
            return False

        # Check cooldown
        sensor_key = f"{alert.anomaly.sensor_type}_{alert.anomaly.sensor_id}"
        last_sent = self._cooldowns.get(sensor_key)

        if last_sent:
            cooldown = self._cooldown_minutes.get(alert.severity, 15)
            if datetime.utcnow() - last_sent < timedelta(minutes=cooldown):
                self.logger.debug(f"Email for {sensor_key} in cooldown")
                return False

        try:
            # Create message
            message = MIMEMultipart("alternative")
            message["Subject"] = f"[{alert.severity.upper()}] Anomaly Detected - {alert.anomaly.sensor_type}"
            message["From"] = self.sender_email
            message["To"] = ", ".join(self.recipients)

            # HTML body
            html = self._format_email_html(alert)
            html_part = MIMEText(html, "html")
            message.attach(html_part)

            # Send email
            with smtplib.SMTP(self.smtp_server, self.smtp_port) as server:
                server.starttls()
                server.login(self.sender_email, self.sender_password)
                server.send_message(message)

            # Update cooldown
            self._cooldowns[sensor_key] = datetime.utcnow()
            return True

        except Exception as e:
            self.logger.error(f"Email alert failed: {e}")
            return False

    def _format_email_html(self, alert: Alert) -> str:
        """Format alert as HTML email."""
        severity_colors = {
            "low": "#FFA500",
            "medium": "#FF6347",
            "high": "#DC143C",
        }

        color = severity_colors.get(alert.severity, "#808080")

        return f"""
        <html>
        <body>
            <h2 style="color: {color};">Anomaly Detected</h2>
            <table border="1" cellpadding="5">
                <tr><td><b>Alert ID</b></td><td>{alert.id}</td></tr>
                <tr><td><b>Timestamp</b></td><td>{alert.timestamp}</td></tr>
                <tr><td><b>Severity</b></td><td><span style="color: {color}; font-weight: bold;">{alert.severity.upper()}</span></td></tr>
                <tr><td><b>Sensor Type</b></td><td>{alert.anomaly.sensor_type}</td></tr>
                <tr><td><b>Sensor ID</b></td><td>{alert.anomaly.sensor_id}</td></tr>
                <tr><td><b>Value</b></td><td>{alert.anomaly.value}</td></tr>
                <tr><td><b>Anomaly Score</b></td><td>{alert.anomaly.anomaly_score:.4f}</td></tr>
                <tr><td><b>Threshold</b></td><td>{alert.anomaly.threshold_used:.4f}</td></tr>
                <tr><td><b>Processing Time</b></td><td>{alert.anomaly.processing_time_ms:.2f}ms</td></tr>
            </table>
            <p><i>This is an automated alert from the Anomaly Detection System.</i></p>
        </body>
        </html>
        """


class WebhookAlertChannel(AlertChannel):
    """Webhook alert channel for HTTP POST alerts."""

    def __init__(self, config: Dict[str, Any]):
        super().__init__(config)
        self.url = config.get("url", "")
        self.headers = config.get("headers", {})
        self.timeout = config.get("timeout", 10)

        # Cooldown tracking
        self._cooldowns: Dict[str, datetime] = {}
        self._cooldown_minutes = {
            "low": 30,
            "medium": 15,
            "high": 5,
        }

    async def send(self, alert: Alert) -> bool:
        if not self.enabled or not self.url:
            return False

        # Check cooldown
        sensor_key = f"{alert.anomaly.sensor_type}_{alert.anomaly.sensor_id}"
        last_sent = self._cooldowns.get(sensor_key)

        if last_sent:
            cooldown = self._cooldown_minutes.get(alert.severity, 15)
            if datetime.utcnow() - last_sent < timedelta(minutes=cooldown):
                return False

        try:
            payload = alert.to_dict()
            payload["webhook_timestamp"] = datetime.utcnow().isoformat()

            async with aiohttp.ClientSession() as session:
                async with session.post(
                    self.url,
                    json=payload,
                    headers=self.headers,
                    timeout=aiohttp.ClientTimeout(total=self.timeout)
                ) as response:
                    if 200 <= response.status < 300:
                        self._cooldowns[sensor_key] = datetime.utcnow()
                        return True
                    else:
                        error_text = await response.text()
                        self.logger.error(f"Webhook failed: {response.status} - {error_text}")
                        return False

        except asyncio.TimeoutError:
            self.logger.error(f"Webhook timeout for {self.url}")
            return False
        except Exception as e:
            self.logger.error(f"Webhook alert failed: {e}")
            return False


class AlertManager:
    """
    Central alert management system.
    Coordinates multiple alert channels with rate limiting and filtering.
    """

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        self.config = config or get_config().alerts
        self.logger = get_logger("alert_manager")
        self.metrics = get_metrics()

        # Initialize rate limiter
        rate_limit_config = self.config.rate_limiting
        self.rate_limiter = RateLimiter(
            max_alerts_per_hour=rate_limit_config.get("max_alerts_per_hour", 100),
            burst_size=rate_limit_config.get("burst_size", 10),
        )

        # Initialize alert channels
        self.channels: Dict[str, AlertChannel] = {}
        for channel_config in self.config.channels:
            channel_type = channel_config.get("type", "")
            if channel_type == "log":
                self.channels["log"] = LogAlertChannel(channel_config)
            elif channel_type == "email":
                self.channels["email"] = EmailAlertChannel(channel_config)
            elif channel_type == "webhook":
                self.channels["webhook"] = WebhookAlertChannel(channel_config)

        # Severity level configuration
        self.severity_levels = self.config.severity_levels

        # Alert history
        self.alert_history: List[Alert] = []
        self.max_history = 1000

        self.enabled = self.config.get("enabled", True)

    def _generate_alert_id(self, anomaly: AnomalyResult) -> str:
        """Generate unique alert ID."""
        data = f"{anomaly.timestamp}_{anomaly.sensor_type}_{anomaly.sensor_id}"
        return hashlib.md5(data.encode()).hexdigest()[:12]

    def _calculate_severity(self, anomaly: AnomalyResult) -> str:
        """Calculate severity level from anomaly score."""
        score = anomaly.anomaly_score

        for level, config in self.severity_levels.items():
            score_range = config.get("score_range", [])
            if len(score_range) == 2:
                if score_range[0] <= score < score_range[1]:
                    return level

        return "medium"

    async def send_alert(self, anomaly: AnomalyResult) -> Optional[Alert]:
        """
        Send alert for an anomaly through configured channels.

        Args:
            anomaly: Anomaly result to alert on

        Returns:
            Alert object if sent, None if filtered
        """
        if not self.enabled:
            return None

        # Check rate limit
        if not self.rate_limiter.is_allowed():
            self.logger.warning("Alert rate limit exceeded")
            return None

        # Calculate severity
        severity = self._calculate_severity(anomaly)

        # Create alert
        alert = Alert(
            id=self._generate_alert_id(anomaly),
            timestamp=datetime.utcnow(),
            anomaly=anomaly,
            severity=severity,
            channel="multi",
        )

        # Send through all enabled channels
        sent_channels = []
        for channel_name, channel in self.channels.items():
            if channel.enabled:
                try:
                    alert.channel = channel_name
                    if await channel.send(alert):
                        sent_channels.append(channel_name)
                        self.metrics.record_alert(channel=channel_name, severity=severity)
                except Exception as e:
                    self.logger.error(f"Channel {channel_name} failed: {e}")
                    alert.error = str(e)

        alert.sent = len(sent_channels) > 0

        # Add to history
        self.alert_history.append(alert)
        if len(self.alert_history) > self.max_history:
            self.alert_history.pop(0)

        return alert if alert.sent else None

    async def send_batch_alerts(self, anomalies: List[AnomalyResult]) -> List[Alert]:
        """
        Send alerts for multiple anomalies.

        Args:
            anomalies: List of anomaly results

        Returns:
            List of sent alerts
        """
        sent = []
        for anomaly in anomalies:
            alert = await self.send_alert(anomaly)
            if alert:
                sent.append(alert)

        return sent

    def get_alert_history(
        self,
        limit: int = 100,
        severity: Optional[str] = None,
        sensor_type: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """
        Get alert history with optional filtering.

        Args:
            limit: Maximum number of alerts to return
            severity: Filter by severity level
            sensor_type: Filter by sensor type

        Returns:
            List of alert dictionaries
        """
        history = self.alert_history[-limit:]

        if severity:
            history = [a for a in history if a.severity == severity]

        if sensor_type:
            history = [a for a in history if a.anomaly.sensor_type == sensor_type]

        return [alert.to_dict() for alert in history]

    def get_statistics(self) -> Dict[str, Any]:
        """Get alert statistics."""
        if not self.alert_history:
            return {"total_alerts": 0}

        total = len(self.alert_history)
        by_severity = {}
        by_channel = {}
        by_sensor = {}

        for alert in self.alert_history:
            # Count by severity
            by_severity[alert.severity] = by_severity.get(alert.severity, 0) + 1

            # Count by channel
            by_channel[alert.channel] = by_channel.get(alert.channel, 0) + 1

            # Count by sensor
            sensor = alert.anomaly.sensor_type
            by_sensor[sensor] = by_sensor.get(sensor, 0) + 1

        # Recent alerts (last hour)
        hour_ago = datetime.utcnow() - timedelta(hours=1)
        recent_count = sum(
            1 for a in self.alert_history
            if a.timestamp > hour_ago
        )

        return {
            "total_alerts": total,
            "by_severity": by_severity,
            "by_channel": by_channel,
            "by_sensor_type": by_sensor,
            "last_hour_count": recent_count,
            "enabled_channels": [
                name for name, ch in self.channels.items() if ch.enabled
            ],
            "rate_limiter": {
                "max_per_hour": self.rate_limiter.max_per_hour,
                "burst_tokens": self.rate_limiter.burst_tokens,
            },
        }


# Global alert manager instance
_alert_manager: Optional[AlertManager] = None


def get_alert_manager() -> AlertManager:
    """Get the global alert manager instance."""
    global _alert_manager
    if _alert_manager is None:
        _alert_manager = AlertManager()
    return _alert_manager
