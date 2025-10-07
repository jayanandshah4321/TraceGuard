#!/bin/bash

# TraceGuard Startup Script

echo "🚀 Starting TraceGuard Observability System..."

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker is not running. Please start Docker first."
    exit 1
fi

# Start infrastructure services
echo "📦 Starting infrastructure services (Kafka, Elasticsearch, Kibana, Flink)..."
docker-compose up -d

# Wait for services to be ready
echo "⏳ Waiting for services to be ready..."
sleep 30

# Check service health
echo "🔍 Checking service health..."

# Check Kafka
if docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list > /dev/null 2>&1; then
    echo "✅ Kafka is ready"
else
    echo "❌ Kafka is not ready"
fi

# Check Elasticsearch
if curl -s http://localhost:9200/_cluster/health > /dev/null 2>&1; then
    echo "✅ Elasticsearch is ready"
else
    echo "❌ Elasticsearch is not ready"
fi

# Check Kibana
if curl -s http://localhost:5601/api/status > /dev/null 2>&1; then
    echo "✅ Kibana is ready"
else
    echo "❌ Kibana is not ready"
fi

# Install Python dependencies
echo "📚 Installing Python dependencies..."
pip install -r requirements.txt

# Create necessary directories
mkdir -p logs models

# Start TraceGuard application
echo "🎯 Starting TraceGuard application..."
python src/main.py

echo "🎉 TraceGuard is running!"
echo "📊 API Documentation: http://localhost:8000/docs"
echo "📈 Kibana Dashboard: http://localhost:5601"
echo "🔍 Elasticsearch: http://localhost:9200"
