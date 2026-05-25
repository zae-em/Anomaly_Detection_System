"""
Streamlit dashboard for real-time monitoring of the anomaly detection system.
Visualizes time-series data, anomaly scores, drift detection, and alerts.
"""

import streamlit as st
import pandas as pd
import plotly.graph_objects as go
import plotly.express as px
from datetime import datetime, timedelta
from typing import Dict, Any, List
import asyncio
from concurrent.futures import ThreadPoolExecutor
import json

from ..utils.logger import get_logger
from ..utils.config import get_config
from ..utils.metrics import get_metrics


class DataStore:
    """In-memory data store for dashboard state."""

    def __init__(self, max_points: int = 10000):
        self.max_points = max_points
        self.sensor_data: Dict[str, List[Dict]] = {}
        self.anomaly_scores: Dict[str, List[Dict]] = {}
        self.alerts: List[Dict] = []
        self.drift_events: List[Dict] = []

    def add_sensor_reading(self, reading: Dict[str, Any]) -> None:
        """Add a sensor reading to the store."""
        sensor_type = reading.get("sensor_type", "unknown")

        if sensor_type not in self.sensor_data:
            self.sensor_data[sensor_type] = []

        self.sensor_data[sensor_type].append({
            "timestamp": reading.get("timestamp", datetime.utcnow().isoformat()),
            "value": reading.get("value", 0),
            "sensor_id": reading.get("sensor_id", ""),
        })

        # Keep size bounded
        if len(self.sensor_data[sensor_type]) > self.max_points:
            self.sensor_data[sensor_type] = self.sensor_data[sensor_type][-self.max_points:]

    def add_anomaly_score(self, result: Dict[str, Any]) -> None:
        """Add an anomaly score result to the store."""
        sensor_type = result.get("sensor_type", "unknown")

        if sensor_type not in self.anomaly_scores:
            self.anomaly_scores[sensor_type] = []

        self.anomaly_scores[sensor_type].append({
            "timestamp": result.get("timestamp", datetime.utcnow().isoformat()),
            "score": result.get("anomaly_score", 0),
            "threshold": result.get("threshold_used", 0.5),
            "is_anomaly": result.get("is_anomaly", False),
        })

        if len(self.anomaly_scores[sensor_type]) > self.max_points:
            self.anomaly_scores[sensor_type] = self.anomaly_scores[sensor_type][-self.max_points:]

    def add_alert(self, alert: Dict[str, Any]) -> None:
        """Add an alert to the store."""
        self.alerts.append(alert)

        if len(self.alerts) > self.max_points:
            self.alerts = self.alerts[-self.max_points:]

    def add_drift_event(self, event: Dict[str, Any]) -> None:
        """Add a drift event to the store."""
        self.drift_events.append(event)

        if len(self.drift_events) > 1000:
            self.drift_events = self.drift_events[-1000:]

    def get_sensor_data(self, sensor_type: str, limit: int = 1000) -> pd.DataFrame:
        """Get sensor data as DataFrame."""
        data = self.sensor_data.get(sensor_type, [])[-limit:]
        return pd.DataFrame(data)

    def get_anomaly_scores(self, sensor_type: str, limit: int = 1000) -> pd.DataFrame:
        """Get anomaly scores as DataFrame."""
        data = self.anomaly_scores.get(sensor_type, [])[-limit:]
        return pd.DataFrame(data)

    def get_alerts(self, limit: int = 100) -> List[Dict]:
        """Get recent alerts."""
        return self.alerts[-limit:]

    def get_drift_events(self, limit: int = 50) -> List[Dict]:
        """Get recent drift events."""
        return self.drift_events[-limit:]


# Global data store
_data_store = DataStore()


def get_data_store() -> DataStore:
    """Get the global data store instance."""
    return _data_store


def create_time_series_chart(
    df: pd.DataFrame,
    title: str,
    y_column: str,
    color_column: str = None
) -> go.Figure:
    """Create a time series chart using Plotly."""
    if df.empty:
        fig = go.Figure()
        fig.add_annotation(
            text="No data available",
            xref="paper", yref="paper",
            x=0.5, y=0.5, showarrow=False
        )
        return fig

    fig = go.Figure()

    if color_column and color_column in df.columns:
        # Color by column (e.g., anomaly status)
        for value in df[color_column].unique():
            subset = df[df[color_column] == value]
            color = "red" if value else "blue"
            fig.add_trace(go.Scatter(
                x=subset["timestamp"],
                y=subset[y_column],
                mode="lines+markers",
                name=f"{'Anomaly' if value else 'Normal'}",
                line=dict(color=color),
                marker=dict(size=4),
            ))
    else:
        fig.add_trace(go.Scatter(
            x=df["timestamp"],
            y=df[y_column],
            mode="lines+markers",
            name=y_column,
            line=dict(color="#1f77b4"),
            marker=dict(size=4),
        ))

    fig.update_layout(
        title=title,
        xaxis_title="Timestamp",
        yaxis_title=y_column,
        hovermode="x unified",
        height=300,
        margin=dict(l=0, r=0, t=30, b=0),
    )

    return fig


def create_gauge_chart(
    value: float,
    title: str,
    max_value: float = 1.0,
    threshold: float = 0.5
) -> go.Figure:
    """Create a gauge chart for metrics."""
    # Determine color based on threshold
    if value < threshold * 0.7:
        color = "green"
    elif value < threshold:
        color = "yellow"
    else:
        color = "red"

    fig = go.Figure(go.Indicator(
        mode="gauge+number",
        value=value,
        title={"text": title},
        gauge={
            "axis": {"range": [0, max_value]},
            "bar": {"color": color},
            "steps": [
                {"range": [0, threshold * 0.7], "color": "lightgreen"},
                {"range": [threshold * 0.7, threshold], "color": "yellow"},
                {"range": [threshold, max_value], "color": "lightcoral"},
            ],
            "threshold": {
                "line": {"color": "red", "width": 4},
                "thickness": 0.75,
                "value": threshold,
            },
        },
    ))

    fig.update_layout(height=250, margin=dict(l=0, r=0, t=30, b=0))
    return fig


def render_overview_tab(config: Any, metrics_collector: Any) -> None:
    """Render the overview tab with system status."""
    st.header("System Overview")

    # System status metrics
    col1, col2, col3, col4 = st.columns(4)

    with col1:
        st.metric("Environment", config.app.get("environment", "unknown"))

    with col2:
        st.metric("Version", config.app.get("version", "1.0.0"))

    with col3:
        data_store = get_data_store()
        total_readings = sum(len(d) for d in data_store.sensor_data.values())
        st.metric("Total Readings", total_readings)

    with col4:
        total_alerts = len(data_store.alerts)
        st.metric("Total Alerts", total_alerts, delta_color="inverse" if total_alerts > 0 else "normal")

    st.subheader("Kafka Topics")
    topics = config.kafka.topics
    st.json(topics)

    st.subheader("Model Configuration")
    model_config = {
        "type": config.model.type,
        "threshold": config.model.prediction_threshold,
        "retraining": config.model.retraining.get("enabled", False),
        "drift_detection": config.drift_detection.enabled,
    }
    st.json(model_config)


def render_sensors_tab(config: Any) -> None:
    """Render the sensors tab with time-series data."""
    st.header("Sensor Data")

    data_store = get_data_store()

    # Sensor selector
    sensor_types = list(data_store.sensor_data.keys())
    if not sensor_types:
        st.warning("No sensor data available yet")
        return

    selected_sensor = st.selectbox("Select Sensor", sensor_types)

    # Time range selector
    time_range = st.slider(
        "Data Points",
        min_value=100,
        max_value=5000,
        value=1000,
        step=100,
    )

    # Get data
    df = data_store.get_sensor_data(selected_sensor, limit=time_range)

    if df.empty:
        st.warning(f"No data available for {selected_sensor}")
        return

    # Convert timestamp
    df["timestamp"] = pd.to_datetime(df["timestamp"])

    # Time series chart
    fig = create_time_series_chart(
        df,
        f"{selected_sensor.title()} Over Time",
        "value"
    )
    st.plotly_chart(fig, use_container_width=True)

    # Statistics
    col1, col2, col3, col4 = st.columns(4)

    with col1:
        st.metric("Current Value", f"{df['value'].iloc[-1]:.2f}")

    with col2:
        st.metric("Mean", f"{df['value'].mean():.2f}")

    with col3:
        st.metric("Std Dev", f"{df['value'].std():.2f}")

    with col4:
        st.metric("Min / Max", f"{df['value'].min():.2f} / {df['value'].max():.2f}")


def render_anomalies_tab(config: Any) -> None:
    """Render the anomalies tab with anomaly scores."""
    st.header("Anomaly Detection")

    data_store = get_data_store()

    # Sensor selector
    sensor_types = list(data_store.anomaly_scores.keys())
    if not sensor_types:
        st.warning("No anomaly data available yet")
        return

    selected_sensor = st.selectbox("Select Sensor", sensor_types, key="anomaly_sensor")

    # Time range
    time_range = st.slider(
        "Data Points",
        min_value=100,
        max_value=5000,
        value=1000,
        step=100,
        key="anomaly_range"
    )

    # Get data
    df = data_store.get_anomaly_scores(selected_sensor, limit=time_range)

    if df.empty:
        st.warning(f"No anomaly data available for {selected_sensor}")
        return

    # Convert timestamp
    df["timestamp"] = pd.to_datetime(df["timestamp"])

    # Anomaly score chart with threshold
    fig = go.Figure()

    # Add threshold line
    if not df.empty:
        threshold = df["threshold"].iloc[-1]
        fig.add_hline(
            y=threshold,
            line_dash="dash",
            line_color="red",
            annotation_text=f"Threshold: {threshold:.3f}"
        )

    # Color by anomaly status
    for is_anomaly in [False, True]:
        subset = df[df["is_anomaly"] == is_anomaly]
        if not subset.empty:
            fig.add_trace(go.Scatter(
                x=subset["timestamp"],
                y=subset["score"],
                mode="markers",
                name=f"{'Anomaly' if is_anomaly else 'Normal'}",
                marker=dict(
                    color="red" if is_anomaly else "blue",
                    size=8 if is_anomaly else 4,
                ),
            ))

    fig.update_layout(
        title=f"Anomaly Scores - {selected_sensor.title()}",
        xaxis_title="Timestamp",
        yaxis_title="Anomaly Score",
        hovermode="x unified",
        height=400,
    )

    st.plotly_chart(fig, use_container_width=True)

    # Statistics
    col1, col2, col3 = st.columns(3)

    with col1:
        anomaly_count = df["is_anomaly"].sum()
        st.metric("Anomalies Detected", int(anomaly_count))

    with col2:
        current_score = df["score"].iloc[-1]
        st.metric("Current Score", f"{current_score:.3f}")

    with col3:
        avg_score = df["score"].mean()
        st.metric("Average Score", f"{avg_score:.3f}")


def render_drift_tab(config: Any) -> None:
    """Render the concept drift detection tab."""
    st.header("Concept Drift Detection")

    data_store = get_data_store()

    # Drift events
    drift_events = data_store.get_drift_events(limit=100)

    if drift_events:
        st.subheader("Recent Drift Events")

        # Create DataFrame for display
        drift_df = pd.DataFrame(drift_events)
        drift_df["timestamp"] = pd.to_datetime(drift_df["timestamp"])

        st.dataframe(
            drift_df[["timestamp", "method", "confidence", "action"]].sort_values("timestamp", ascending=False),
            use_container_width=True,
        )

        # Drift timeline chart
        fig = go.Figure()

        for method in drift_df["method"].unique():
            method_events = drift_df[drift_df["method"] == method]
            fig.add_trace(go.Scatter(
                x=method_events["timestamp"],
                y=method_events["confidence"],
                mode="markers+lines",
                name=method.upper(),
                marker=dict(size=10),
            ))

        fig.update_layout(
            title="Drift Detection Timeline",
            xaxis_title="Timestamp",
            yaxis_title="Confidence",
            height=300,
        )

        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No drift events detected yet")

    # Drift detector statistics
    st.subheader("Detector Configuration")
    drift_config = {
        "enabled": config.drift_detection.enabled,
        "method": config.drift_detection.method,
        "alert_threshold": config.drift_detection.alert_threshold,
        "recovery_strategy": config.drift_detection.recovery_strategy,
    }
    st.json(drift_config)


def render_alerts_tab(config: Any) -> None:
    """Render the alerts tab."""
    st.header("Alert History")

    data_store = get_data_store()

    # Filters
    col1, col2 = st.columns(2)

    with col1:
        severity_filter = st.multiselect(
            "Severity",
            ["low", "medium", "high"],
            default=["low", "medium", "high"],
        )

    with col2:
        limit = st.slider("Show Last N Alerts", 10, 500, 100)

    # Get filtered alerts
    alerts = data_store.get_alerts(limit=limit)
    if severity_filter:
        alerts = [a for a in alerts if a.get("severity") in severity_filter]

    if alerts:
        # Create DataFrame
        alert_df = pd.DataFrame(alerts)
        alert_df["timestamp"] = pd.to_datetime(alert_df["timestamp"])

        # Display alerts
        st.dataframe(
            alert_df.sort_values("timestamp", ascending=False),
            use_container_width=True,
        )

        # Alert by severity chart
        severity_counts = alert_df["severity"].value_counts()

        fig = go.Figure(data=[
            go.Bar(
                x=severity_counts.index,
                y=severity_counts.values,
                marker_color=["green", "orange", "red"],
            )
        ])

        fig.update_layout(
            title="Alerts by Severity",
            xaxis_title="Severity",
            yaxis_title="Count",
            height=300,
        )

        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No alerts found matching the criteria")


def render_metrics_tab(config: Any, metrics_collector: Any) -> None:
    """Render the Prometheus metrics tab."""
    st.header("System Metrics")

    # Get current metrics
    data_store = get_data_store()

    # Calculate metrics from data store
    col1, col2, col3 = st.columns(3)

    with col1:
        total_readings = sum(len(d) for d in data_store.sensor_data.values())
        st.metric("Messages Processed", total_readings)

    with col2:
        total_anomalies = sum(
            sum(1 for s in scores if s.get("is_anomaly", False))
            for scores in data_store.anomaly_scores.values()
        )
        st.metric("Anomalies Detected", total_anomalies)

    with col3:
        total_alerts = len(data_store.alerts)
        st.metric("Alerts Sent", total_alerts)

    # Recent alerts
    st.subheader("Recent Alerts")
    recent_alerts = data_store.get_alerts(limit=10)

    if recent_alerts:
        for alert in recent_alerts[-5:][::-1]:
            severity = alert.get("severity", "unknown")
            severity_emoji = {
                "low": "🟢",
                "medium": "🟡",
                "high": "🔴",
            }.get(severity, "⚪")

            st.info(
                f"{severity_emoji} **{severity.upper()}** - "
                f"{alert.get('anomaly', {}).get('sensor_type', 'unknown')}: "
                f"{alert.get('anomaly', {}).get('value', 0):.2f} "
                f"(score: {alert.get('anomaly', {}).get('anomaly_score', 0):.3f})"
            )


def main() -> None:
    """Main Streamlit application."""
    st.set_page_config(
        page_title="Anomaly Detection Dashboard",
        page_icon="📊",
        layout="wide",
        initial_sidebar_state="expanded",
    )

    # Load configuration
    config = get_config()
    metrics_collector = get_metrics()

    # Start metrics server
    try:
        metrics_collector.start_server(port=9091)
    except:
        pass  # Already running

    # Sidebar
    st.sidebar.title("Navigation")
    page = st.sidebar.radio(
        "Go to",
        ["Overview", "Sensors", "Anomalies", "Drift Detection", "Alerts", "Metrics"],
    )

    # Auto-refresh
    auto_refresh = st.sidebar.checkbox("Auto Refresh", value=True)
    if auto_refresh:
        refresh_interval = st.sidebar.slider("Refresh Interval (s)", 1, 60, 5)
        st_autorefresh = st.sidebar.empty()
        st_autorefresh.caption(f"Refreshing every {refresh_interval}s")
        # Note: st_autorefresh is a placeholder; actual refresh requires rerun

    # Render selected page
    if page == "Overview":
        render_overview_tab(config, metrics_collector)
    elif page == "Sensors":
        render_sensors_tab(config)
    elif page == "Anomalies":
        render_anomalies_tab(config)
    elif page == "Drift Detection":
        render_drift_tab(config)
    elif page == "Alerts":
        render_alerts_tab(config)
    elif page == "Metrics":
        render_metrics_tab(config, metrics_collector)

    # Auto-refresh
    if auto_refresh:
        import time
        time.sleep(refresh_interval)
        st.rerun()


if __name__ == "__main__":
    main()
