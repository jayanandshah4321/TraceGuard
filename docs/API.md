# TraceGuard API Documentation

## Overview
TraceGuard provides a comprehensive REST API for log anomaly detection, predictive alerts, and automated insights.

## Base URL
```
http://localhost:8000
```

## Authentication
Currently, the API does not require authentication. In production, implement proper authentication.

## Endpoints

### 1. Health Check
**GET** `/health`

Check the health status of all TraceGuard components.

**Response:**
```json
{
  "status": "healthy",
  "timestamp": "2023-12-07T10:30:00Z",
  "components": {
    "otel_collector": "running",
    "flink_processor": "running",
    "anomaly_detector": "running",
    "llm_service": "running",
    "alert_manager": "running",
    "elasticsearch": "running"
  }
}
```

### 2. System Metrics
**GET** `/metrics`

Get comprehensive system metrics including log statistics and anomaly rates.

**Response:**
```json
{
  "logs": {
    "total_logs": 1500,
    "anomaly_count": 45,
    "anomaly_rate": 0.03,
    "by_level": {
      "INFO": 900,
      "WARNING": 300,
      "ERROR": 200,
      "CRITICAL": 100
    },
    "by_service": {
      "user-service": 500,
      "auth-service": 400,
      "payment-service": 600
    }
  },
  "anomalies": {
    "total_anomalies": 45,
    "avg_score": 0.75,
    "by_severity": {
      "low": 20,
      "medium": 15,
      "high": 10
    },
    "by_model": {
      "isolation_forest": 25,
      "lstm": 15,
      "prophet": 5
    }
  },
  "timestamp": "2023-12-07T10:30:00Z"
}
```

### 3. Get Anomalies
**GET** `/anomalies`

Retrieve recent anomalies with optional filtering.

**Query Parameters:**
- `limit` (int, optional): Number of anomalies to return (default: 100)
- `severity` (string, optional): Filter by severity (low, medium, high, critical)
- `service` (string, optional): Filter by service name
- `time_range` (string, optional): Time range (default: "1h")

**Example:**
```
GET /anomalies?limit=50&severity=high&time_range=24h
```

**Response:**
```json
{
  "anomalies": [
    {
      "timestamp": "2023-12-07T10:25:00Z",
      "anomaly_id": "anomaly_001",
      "anomaly_score": 0.85,
      "model_used": "ensemble",
      "confidence": 0.9,
      "explanation": "High error rate detected",
      "severity": "high",
      "service": "payment-service"
    }
  ],
  "count": 1,
  "timestamp": "2023-12-07T10:30:00Z"
}
```

### 4. Get Logs
**GET** `/logs`

Retrieve recent logs with optional filtering.

**Query Parameters:**
- `limit` (int, optional): Number of logs to return (default: 100)
- `level` (string, optional): Filter by log level
- `service` (string, optional): Filter by service name
- `time_range` (string, optional): Time range (default: "1h")

**Example:**
```
GET /logs?limit=50&level=ERROR&service=payment-service
```

### 5. Analyze Logs
**POST** `/analyze`

Analyze a log entry for anomalies and generate insights.

**Request Body:**
```json
{
  "timestamp": "2023-12-07T10:30:00Z",
  "level": "ERROR",
  "message": "Database connection failed",
  "service": "user-service",
  "trace_id": "trace_123456",
  "span_id": "span_789",
  "attributes": {
    "user_id": 12345,
    "request_id": "req_abc123"
  }
}
```

**Response:**
```json
{
  "anomaly_detected": true,
  "anomaly_score": 0.85,
  "model_used": "ensemble",
  "confidence": 0.9,
  "explanation": "High error rate detected; Database connection issues",
  "insight": {
    "insight_type": "anomaly_analysis",
    "title": "Database Connection Anomaly",
    "description": "Unusual pattern of database connection failures detected",
    "confidence": 0.85,
    "recommendations": [
      "Check database server health",
      "Review connection pool settings",
      "Monitor database metrics"
    ],
    "root_cause": "Potential database server overload",
    "impact_assessment": "High impact on user authentication"
  },
  "timestamp": "2023-12-07T10:30:00Z"
}
```

### 6. Generate Insights
**POST** `/insights/generate`

Generate LLM-powered insights for various scenarios.

**Request Body:**
```json
{
  "insight_type": "anomaly",
  "data": {
    "anomaly_score": 0.85,
    "model_used": "ensemble",
    "explanation": "High error rate detected",
    "original_event": {
      "data": {
        "service": "payment-service",
        "level": "ERROR",
        "message": "Payment processing failed"
      }
    }
  }
}
```

**Insight Types:**
- `anomaly`: Analyze detected anomalies
- `trend`: Analyze system trends
- `rca`: Root cause analysis

### 7. Dashboard Data
**GET** `/dashboard`

Get comprehensive dashboard data including metrics, recent anomalies, and logs.

**Response:**
```json
{
  "metrics": {
    "logs": { /* log statistics */ },
    "anomalies": { /* anomaly statistics */ }
  },
  "recent_anomalies": [ /* recent anomalies */ ],
  "recent_logs": [ /* recent logs */ ],
  "timestamp": "2023-12-07T10:30:00Z"
}
```

### 8. Test Alert
**POST** `/alerts/test`

Test the alerting system by sending a test alert.

**Request Body:**
```json
{
  "title": "Test Alert",
  "message": "This is a test alert",
  "severity": "medium",
  "service": "test-service",
  "metadata": {
    "test": true
  }
}
```

## Error Responses

All endpoints return appropriate HTTP status codes:

- `200 OK`: Success
- `400 Bad Request`: Invalid request parameters
- `500 Internal Server Error`: Server error

**Error Response Format:**
```json
{
  "detail": "Error message",
  "timestamp": "2023-12-07T10:30:00Z"
}
```

## Rate Limiting

Currently, no rate limiting is implemented. In production, implement appropriate rate limiting based on your requirements.

## Examples

### Python Client Example

```python
import requests
import json

# Health check
response = requests.get("http://localhost:8000/health")
print(response.json())

# Analyze a log
log_data = {
    "timestamp": "2023-12-07T10:30:00Z",
    "level": "ERROR",
    "message": "Database connection failed",
    "service": "user-service"
}

response = requests.post(
    "http://localhost:8000/analyze",
    json=log_data
)
result = response.json()

if result["anomaly_detected"]:
    print(f"Anomaly detected: {result['explanation']}")
```

### cURL Examples

```bash
# Health check
curl http://localhost:8000/health

# Get recent anomalies
curl "http://localhost:8000/anomalies?limit=10&severity=high"

# Analyze a log
curl -X POST http://localhost:8000/analyze \
  -H "Content-Type: application/json" \
  -d '{
    "timestamp": "2023-12-07T10:30:00Z",
    "level": "ERROR",
    "message": "Database connection failed",
    "service": "user-service"
  }'

# Test alert
curl -X POST http://localhost:8000/alerts/test \
  -H "Content-Type: application/json" \
  -d '{
    "title": "Test Alert",
    "message": "This is a test alert",
    "severity": "medium",
    "service": "test-service"
  }'
```

## WebSocket Support

WebSocket support for real-time updates is planned for future releases.

## SDKs

Official SDKs for Python, JavaScript, and Go are planned for future releases.
