# Anomaly Detection System

A production-ready real-time anomaly detection system for time-series data.

## Project Structure

```
anomaly_detection_system/
├── config/                 # Configuration files
│   ├── config.yml         # Main configuration
│   └── prometheus.yml     # Prometheus metrics config
├── src/                   # Source code
│   ├── models/           # ML models
│   │   ├── anomaly_detector.py
│   │   └── drift_detector.py
│   ├── streaming/        # Kafka streaming
│   │   ├── data_producer.py
│   │   └── kafka_consumer.py
│   ├── api/              # APIs and dashboards
│   │   ├── alerting.py
│   │   └── dashboard.py
│   └── utils/            # Utilities
│       ├── config.py
│       ├── logger.py
│       └── metrics.py
├── tests/                # Tests
├── data/                 # Data storage
├── logs/                 # Log files
├── main.py              # Main entry point
├── run_producer.py      # Producer script
├── run_consumer.py      # Consumer script
├── run_dashboard.py     # Dashboard script
└── docker-compose.yml   # Docker services
```

## Quick Start

1. Start infrastructure: `docker-compose up -d`
2. Install dependencies: `pip install -r requirements.txt`
3. Run system: `python main.py --components all`

## Key Components

### ML Models
- Isolation Forest for anomaly detection
- Adaptive thresholding for false positive reduction
- Concept drift detection (ADWIN, DDM, EDDM)

### Streaming
- Kafka-based data pipeline
- Real-time inference and alerting
- Online learning support

### Monitoring
- Streamlit dashboard
- Prometheus metrics
- Multi-channel alerts
