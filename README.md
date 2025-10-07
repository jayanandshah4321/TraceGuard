# TraceGuard: Log Anomaly Detection, Predictive Alerts & Automated Fixes

## Overview
TraceGuard is an AI/ML-powered observability system that unifies telemetry data, detects anomalies in real-time, predicts potential failures, and provides explainable alerts for faster recovery in modern distributed systems.

## Architecture

### Components
- **OpenTelemetry SDK**: Log collection from microservices
- **Kafka Cluster**: High-throughput message streaming
- **Flink Processor**: Real-time stream processing with ML models
- **ML Models**: Isolation Forest, LSTM, Prophet for anomaly detection
- **Elasticsearch**: Data storage and indexing
- **Kibana**: Visualization and dashboards
- **LLM Service**: Explainable insights generation
- **Alerting**: PagerDuty, Email, Slack notifications

### Data Flow
1. Microservices → OTel SDK → OTel Collector
2. OTel Collector → Kafka Cluster
3. Kafka → Flink Processor → ML Models
4. Flink → Elasticsearch → Kibana
5. ML Models → LLM Service → Alerting

## Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.9+
- Java 11+ (for Flink)

### Installation
```bash
# Clone the repository
git clone <repository-url>
cd TraceGuard-2

# Start the infrastructure
docker-compose up -d

# Install Python dependencies
pip install -r requirements.txt

# Start the services
python src/main.py
```

## Features
- **Real-time Anomaly Detection**: ML-based detection of unknown patterns
- **Predictive Alerts**: Early warning system for potential failures
- **Explainable Insights**: LLM-powered root cause analysis
- **Automated Fixes**: AI-driven remediation suggestions
- **Unified Telemetry**: OpenTelemetry integration across all services

## Project Structure
```
TraceGuard-2/
├── src/                    # Source code
│   ├── collectors/         # OpenTelemetry collectors
│   ├── flink/             # Flink stream processing
│   ├── ml/                # ML models and training
│   ├── llm/               # LLM service for insights
│   ├── alerting/          # Alerting system
│   └── api/               # REST API endpoints
├── config/                # Configuration files
├── docker/                # Docker configurations
├── tests/                 # Test suites
└── docs/                  # Documentation
```

## License
MIT License
