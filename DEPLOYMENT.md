# TraceGuard Deployment Guide

## Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.9+
- Java 11+ (for Flink)
- 8GB+ RAM recommended

### 1. Clone and Setup
```bash
git clone <repository-url>
cd TraceGuard-2
```

### 2. Configure Environment
```bash
# Copy and edit configuration
cp config.env.example .env
# Edit .env with your API keys and settings
```

### 3. Start Infrastructure
```bash
# Start all services
docker-compose up -d

# Wait for services to be ready (2-3 minutes)
./scripts/start.sh
```

### 4. Verify Installation
```bash
# Test the system
./scripts/test.sh

# Check API documentation
open http://localhost:8000/docs
```

## Architecture Overview

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Microservices │───▶│  OTel Collector │───▶│   Kafka Cluster │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                                       │
                                                       ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Alert Manager │◀───│   LLM Service   │◀───│ Flink Processor │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         ▼                       ▼                       ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│ PagerDuty/Email │    │   Elasticsearch │    │  ML Models      │
│     /Slack      │    │     /Kibana     │    │ (IF/LSTM/Prophet)│
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

## Service Endpoints

| Service | URL | Description |
|---------|-----|-------------|
| TraceGuard API | http://localhost:8000 | Main API |
| Kibana | http://localhost:5601 | Visualization |
| Elasticsearch | http://localhost:9200 | Search & Analytics |
| Flink Dashboard | http://localhost:8081 | Stream Processing |

## Configuration

### Environment Variables
Key configuration options in `.env`:

```bash
# OpenTelemetry
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317
OTEL_SERVICE_NAME=traceguard

# Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC_LOGS=traceguard-logs

# Elasticsearch
ELASTICSEARCH_HOST=localhost:9200
ELASTICSEARCH_INDEX_LOGS=traceguard-logs

# ML Models
ML_MODEL_PATH=./models
ISOLATION_FOREST_CONTAMINATION=0.1

# LLM (Optional)
OPENAI_API_KEY=your_openai_api_key_here
LLM_MODEL=gpt-3.5-turbo

# Alerting (Optional)
PAGERDUTY_API_KEY=your_pagerduty_api_key
SLACK_WEBHOOK_URL=your_slack_webhook_url
EMAIL_USERNAME=your_email@gmail.com
EMAIL_PASSWORD=your_app_password
```

## Usage Examples

### 1. Generate Sample Logs
```bash
# Run sample log generator
python examples/sample_logs.py
```

### 2. Test API Endpoints
```bash
# Health check
curl http://localhost:8000/health

# Get metrics
curl http://localhost:8000/metrics

# Analyze a log
curl -X POST http://localhost:8000/analyze \
  -H "Content-Type: application/json" \
  -d '{
    "timestamp": "2023-12-07T10:30:00Z",
    "level": "ERROR",
    "message": "Database connection failed",
    "service": "user-service"
  }'
```

### 3. View Dashboards
- **Kibana**: http://localhost:5601
- **API Docs**: http://localhost:8000/docs
- **Flink Dashboard**: http://localhost:8081

## Monitoring

### Health Checks
```bash
# Check all services
docker-compose ps

# Check logs
docker-compose logs -f traceguard

# Check specific service
docker-compose logs -f elasticsearch
```

### Metrics
- **API Metrics**: http://localhost:8000/metrics
- **Elasticsearch**: http://localhost:9200/_cluster/health
- **Kafka**: Check via Flink dashboard

## Troubleshooting

### Common Issues

1. **Services not starting**
   ```bash
   # Check Docker resources
   docker system df
   docker system prune
   
   # Restart services
   docker-compose down
   docker-compose up -d
   ```

2. **Elasticsearch not ready**
   ```bash
   # Wait for Elasticsearch
   curl -X GET "localhost:9200/_cluster/health?wait_for_status=yellow&timeout=30s"
   ```

3. **Kafka connection issues**
   ```bash
   # Check Kafka topics
   docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list
   ```

4. **ML models not loading**
   ```bash
   # Check model directory
   ls -la models/
   
   # Retrain models
   curl -X POST http://localhost:8000/retrain
   ```

### Logs
```bash
# View all logs
docker-compose logs -f

# View specific service logs
docker-compose logs -f elasticsearch
docker-compose logs -f kafka
docker-compose logs -f traceguard
```

## Production Deployment

### 1. Security Considerations
- Enable authentication
- Use HTTPS
- Secure API keys
- Network isolation

### 2. Scaling
- Increase Kafka partitions
- Scale Elasticsearch cluster
- Use load balancer for API

### 3. Monitoring
- Set up Prometheus metrics
- Configure alerting
- Log aggregation

### 4. Backup
- Elasticsearch snapshots
- Model backups
- Configuration backups

## Development

### Local Development
```bash
# Install dependencies
pip install -r requirements.txt

# Run tests
python -m pytest tests/

# Start development server
python src/main.py
```

### Adding New Features
1. Create feature branch
2. Implement changes
3. Add tests
4. Update documentation
5. Submit pull request

## Support

For issues and questions:
- Check logs: `docker-compose logs -f`
- Review documentation: `docs/`
- Test endpoints: `./scripts/test.sh`
- API documentation: http://localhost:8000/docs
