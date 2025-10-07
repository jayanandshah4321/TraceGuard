#!/bin/bash

# TraceGuard Test Script

echo "🧪 Testing TraceGuard System..."

# Test API health
echo "🔍 Testing API health..."
if curl -s http://localhost:8000/health | grep -q "healthy"; then
    echo "✅ API health check passed"
else
    echo "❌ API health check failed"
    exit 1
fi

# Test metrics endpoint
echo "📊 Testing metrics endpoint..."
if curl -s http://localhost:8000/metrics > /dev/null; then
    echo "✅ Metrics endpoint accessible"
else
    echo "❌ Metrics endpoint failed"
fi

# Test anomalies endpoint
echo "🔍 Testing anomalies endpoint..."
if curl -s http://localhost:8000/anomalies > /dev/null; then
    echo "✅ Anomalies endpoint accessible"
else
    echo "❌ Anomalies endpoint failed"
fi

# Test logs endpoint
echo "📝 Testing logs endpoint..."
if curl -s http://localhost:8000/logs > /dev/null; then
    echo "✅ Logs endpoint accessible"
else
    echo "❌ Logs endpoint failed"
fi

# Test dashboard endpoint
echo "📈 Testing dashboard endpoint..."
if curl -s http://localhost:8000/dashboard > /dev/null; then
    echo "✅ Dashboard endpoint accessible"
else
    echo "❌ Dashboard endpoint failed"
fi

# Test alert system
echo "🚨 Testing alert system..."
curl -X POST http://localhost:8000/alerts/test \
    -H "Content-Type: application/json" \
    -d '{
        "title": "Test Alert",
        "message": "This is a test alert from TraceGuard",
        "severity": "medium",
        "service": "test-service",
        "metadata": {"test": true}
    }' > /dev/null

if [ $? -eq 0 ]; then
    echo "✅ Alert system test passed"
else
    echo "❌ Alert system test failed"
fi

echo "🎉 TraceGuard system tests completed!"
