# Real-Time Anomaly Detection System

A production-ready, real-time anomaly detection system for time-series data using Kafka, Python ML models, and adaptive thresholding.

## Features

- **Real-time Stream Processing**: Apache Kafka for high-throughput data streaming
- **ML-Based Detection**: Isolation Forest with online learning capabilities
- **Concept Drift Detection**: ADWIN, DDM, EDDM, and Page-Hinkley algorithms
- **Adaptive Thresholding**: Reduces false positives with dynamic threshold adjustment
- **Multi-Channel Alerting**: Email, webhook, and log-based alerts with rate limiting
- **Interactive Dashboard**: Streamlit-based real-time monitoring interface
- **Production MLOps**: Model retraining, drift recovery, and performance monitoring

## Architecture

```
┌─────────────┐      ┌──────────┐      ┌──────────────────┐
│  Data       │─────▶│  Kafka   │─────▶│   Consumer       │
│  Producer   │      │  Broker  │      │   + ML Model     │
└─────────────┘      └──────────┘      └────────┬─────────┘
                                             │
                                             ▼
                                      ┌─────────────┐
                                      │   Alerting  │
                                      │   System    │
                                      └─────────────┘
                                             │
                                             ▼
                                      ┌─────────────┐
                                      │  Dashboard  │
                                      └─────────────┘
```

## Quick Start

### 1. Prerequisites

- Docker and Docker Compose
- Python 3.9+
- 8GB RAM minimum

### 2. Start Infrastructure

```bash
# Start Kafka, Zookeeper, Prometheus, Grafana
docker-compose up -d

# Verify services
docker-compose ps
```

### 3. Install Dependencies

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### 4. Configure System

```bash
# Copy environment template
cp .env.example .env

# Edit configuration (optional)
vim config/config.yml
```

### 5. Run the System

**Option A: Run all components together**
```bash
python main.py --components all
```

**Option B: Run components separately**
```bash
# Terminal 1: Start data producer
python run_producer.py --rate 100

# Terminal 2: Start anomaly detection consumer
python run_consumer.py --initial-training 1000

# Terminal 3: Start dashboard
python run_dashboard.py
```

### 6. Access Dashboards

- **Streamlit Dashboard**: http://localhost:8501
- **Kafka UI**: http://localhost:8080
- **Prometheus**: http://localhost:9090
- **Grafana**: http://localhost:3000 (admin/admin)

## Configuration

### Kafka Configuration

```yaml
kafka:
  bootstrap_servers: ["localhost:9092"]
  topics:
    input: "sensor-data"
    anomalies: "anomalies-detected"
    alerts: "alerts"
```

### Model Configuration

```yaml
model:
  type: "isolation_forest"
  isolation_forest:
    contamination: 0.1
    n_estimators: 100
  retraining:
    enabled: true
    strategy: "periodic"
    interval_hours: 6
```

### Alert Configuration

```yaml
alerts:
  enabled: true
  channels:
    - type: "email"
      enabled: false
      smtp_server: "smtp.gmail.com"
      recipients: ["alert@example.com"]
    - type: "webhook"
      enabled: false
      url: "https://hooks.example.com/anomaly"
```

## Usage Examples

### Custom Data Producer

```python
from src.streaming import DataProducer

producer = DataProducer()
producer.start(duration_seconds=60, rate_ms=100)
```

### Direct Model Usage

```python
from src.models import AnomalyDetector
import numpy as np

# Create detector
detector = AnomalyDetector(config)

# Train with normal data
X_train = np.random.randn(1000, 10)
detector.fit(X_train)

# Detect anomalies
X_test = np.random.randn(1, 10)
scores, predictions = detector.predict(X_test)
```

### Custom Alert Handler

```python
from src.api import get_alert_manager

async def handle_alert(anomaly_result):
    if anomaly_result.is_anomaly:
        # Custom alert logic
        print(f"Anomaly: {anomaly_result.sensor_type}")

alert_manager = get_alert_manager()
```

## Monitoring

### Prometheus Metrics

The system exposes metrics on port 9091:

- `messages_processed_total`: Total messages processed
- `anomalies_detected_total`: Anomalies detected by sensor type
- `drift_detected_total`: Concept drift detections
- `model_retrain_total`: Model retraining events
- `alert_sent_total`: Alerts sent by channel and severity
- `processing_time_seconds`: Message processing latency

### Dashboard Features

- **Real-time time-series visualization**
- **Anomaly score monitoring with thresholds**
- **Concept drift detection timeline**
- **Alert history with severity filtering**
- **System performance metrics**

## Testing

```bash
# Run tests
pytest tests/

# Run with coverage
pytest --cov=src tests/
```

## Production Considerations

1. **Scaling**: Increase Kafka partitions and consumer instances
2. **Persistence**: Configure model checkpointing and state recovery
3. **Security**: Enable SSL/TLS for Kafka, secure alert endpoints
4. **Monitoring**: Set up proper alerting on Prometheus metrics
5. **Resource Management**: Adjust batch sizes and worker pools

## Troubleshooting

### Kafka Connection Issues
```bash
# Check Kafka is running
docker-compose logs kafka

# Verify connectivity
telnet localhost 9092
```

### Model Performance
```bash
# Check model logs
tail -f logs/anomaly_detector.log

# Monitor drift detection
grep "drift" logs/*.log
```

### High False Positives
- Adjust `adaptive_thresholding.percentile` in config
- Increase `model.isolation_forest.contamination`
- Check data quality and feature engineering

## License

MIT License - see LICENSE file for details
