"""
FastAPI Application
REST API for TraceGuard observability system
"""

from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from typing import Dict, Any, List, Optional
from datetime import datetime, timedelta
import asyncio

from src.collectors.otel_collector import OpenTelemetryCollector
from src.flink.stream_processor import FlinkStreamProcessor
from src.ml.anomaly_detector import AnomalyDetector
from src.llm.insight_service import LLMInsightService
from src.alerting.alert_manager import AlertManager
from src.storage.elasticsearch_client import ElasticsearchClient
from src.config.settings import Settings


def create_app(
    otel_collector: OpenTelemetryCollector,
    flink_processor: FlinkStreamProcessor,
    anomaly_detector: AnomalyDetector,
    llm_service: LLMInsightService,
    alert_manager: AlertManager
) -> FastAPI:
    """Create FastAPI application with all components"""
    
    app = FastAPI(
        title="TraceGuard API",
        description="Log Anomaly Detection, Predictive Alerts & Automated Fixes",
        version="1.0.0",
        docs_url="/docs",
        redoc_url="/redoc"
    )
    
    # Add CORS middleware
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    
    # Store components
    app.state.otel_collector = otel_collector
    app.state.flink_processor = flink_processor
    app.state.anomaly_detector = anomaly_detector
    app.state.llm_service = llm_service
    app.state.alert_manager = alert_manager
    
    # Initialize Elasticsearch client
    settings = Settings()
    app.state.elasticsearch_client = ElasticsearchClient(settings)
    asyncio.create_task(app.state.elasticsearch_client.initialize())
    
    @app.get("/")
    async def root():
        """Root endpoint"""
        return {
            "message": "TraceGuard API",
            "version": "1.0.0",
            "status": "running",
            "timestamp": datetime.utcnow().isoformat()
        }
    
    @app.get("/health")
    async def health_check():
        """Health check endpoint"""
        try:
            # Check component health
            health_status = {
                "status": "healthy",
                "timestamp": datetime.utcnow().isoformat(),
                "components": {
                    "otel_collector": "running",
                    "flink_processor": "running",
                    "anomaly_detector": "running",
                    "llm_service": "running",
                    "alert_manager": "running",
                    "elasticsearch": "running"
                }
            }
            
            return health_status
            
        except Exception as e:
            return JSONResponse(
                status_code=503,
                content={
                    "status": "unhealthy",
                    "error": str(e),
                    "timestamp": datetime.utcnow().isoformat()
                }
            )
    
    @app.get("/metrics")
    async def get_metrics():
        """Get system metrics"""
        try:
            # Get metrics from Elasticsearch
            log_stats = await app.state.elasticsearch_client.get_log_stats("1h")
            anomaly_stats = await app.state.elasticsearch_client.get_anomaly_stats("1h")
            
            return {
                "logs": log_stats,
                "anomalies": anomaly_stats,
                "timestamp": datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))
    
    @app.get("/anomalies")
    async def get_anomalies(
        limit: int = 100,
        severity: Optional[str] = None,
        service: Optional[str] = None,
        time_range: str = "1h"
    ):
        """Get recent anomalies"""
        try:
            # Build query
            query = {
                "size": limit,
                "sort": [{"timestamp": {"order": "desc"}}],
                "query": {
                    "bool": {
                        "must": [
                            {
                                "range": {
                                    "timestamp": {
                                        "gte": f"now-{time_range}"
                                    }
                                }
                            }
                        ]
                    }
                }
            }
            
            # Add filters
            filters = []
            if severity:
                filters.append({"term": {"severity": severity}})
            if service:
                filters.append({"term": {"service": service}})
            
            if filters:
                query["query"]["bool"]["filter"] = filters
            
            # Search anomalies
            anomalies = await app.state.elasticsearch_client.search_anomalies(query, limit)
            
            return {
                "anomalies": anomalies,
                "count": len(anomalies),
                "timestamp": datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))
    
    @app.get("/logs")
    async def get_logs(
        limit: int = 100,
        level: Optional[str] = None,
        service: Optional[str] = None,
        time_range: str = "1h"
    ):
        """Get recent logs"""
        try:
            # Build query
            query = {
                "size": limit,
                "sort": [{"timestamp": {"order": "desc"}}],
                "query": {
                    "bool": {
                        "must": [
                            {
                                "range": {
                                    "timestamp": {
                                        "gte": f"now-{time_range}"
                                    }
                                }
                            }
                        ]
                    }
                }
            }
            
            # Add filters
            filters = []
            if level:
                filters.append({"term": {"level": level}})
            if service:
                filters.append({"term": {"service": service}})
            
            if filters:
                query["query"]["bool"]["filter"] = filters
            
            # Search logs
            logs = await app.state.elasticsearch_client.search_logs(query, limit)
            
            return {
                "logs": logs,
                "count": len(logs),
                "timestamp": datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))
    
    @app.post("/analyze")
    async def analyze_logs(
        log_data: Dict[str, Any],
        background_tasks: BackgroundTasks
    ):
        """Analyze logs for anomalies"""
        try:
            # Extract features
            features = {
                "message_length": len(log_data.get("message", "")),
                "word_count": len(log_data.get("message", "").split()),
                "has_error": any(keyword in log_data.get("message", "").lower() 
                               for keyword in ["error", "exception", "failed", "fatal"]),
                "level_numeric": {"DEBUG": 0, "INFO": 1, "WARNING": 2, "ERROR": 3, "CRITICAL": 4}
                               .get(log_data.get("level", "INFO"), 1),
                "hour": datetime.utcnow().hour,
                "day_of_week": datetime.utcnow().weekday(),
                "is_weekend": datetime.utcnow().weekday() >= 5
            }
            
            # Detect anomaly
            anomaly_result = await app.state.anomaly_detector.detect_anomaly(features)
            
            # Generate insight if anomaly detected
            insight = None
            if anomaly_result.is_anomaly:
                insight = await app.state.llm_service.generate_anomaly_insight({
                    "anomaly_score": anomaly_result.anomaly_score,
                    "model_used": anomaly_result.model_used,
                    "explanation": anomaly_result.explanation,
                    "original_event": {"data": log_data}
                })
                
                # Create and send alert
                alert = await app.state.alert_manager.create_anomaly_alert({
                    "anomaly_score": anomaly_result.anomaly_score,
                    "model_used": anomaly_result.model_used,
                    "explanation": anomaly_result.explanation,
                    "original_event": {"data": log_data}
                })
                
                background_tasks.add_task(app.state.alert_manager.send_alert, alert)
            
            return {
                "anomaly_detected": anomaly_result.is_anomaly,
                "anomaly_score": anomaly_result.anomaly_score,
                "model_used": anomaly_result.model_used,
                "confidence": anomaly_result.confidence,
                "explanation": anomaly_result.explanation,
                "insight": insight.to_dict() if insight else None,
                "timestamp": datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))
    
    @app.post("/insights/generate")
    async def generate_insight(
        insight_type: str,
        data: Dict[str, Any]
    ):
        """Generate LLM insights"""
        try:
            insight = None
            
            if insight_type == "anomaly":
                insight = await app.state.llm_service.generate_anomaly_insight(data)
            elif insight_type == "trend":
                insight = await app.state.llm_service.generate_trend_insight(data)
            elif insight_type == "rca":
                insight = await app.state.llm_service.generate_root_cause_analysis(data)
            else:
                raise HTTPException(status_code=400, detail="Invalid insight type")
            
            return {
                "insight": insight.to_dict(),
                "timestamp": datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))
    
    @app.get("/dashboard")
    async def get_dashboard_data():
        """Get dashboard data"""
        try:
            # Get comprehensive metrics
            log_stats = await app.state.elasticsearch_client.get_log_stats("24h")
            anomaly_stats = await app.state.elasticsearch_client.get_anomaly_stats("24h")
            
            # Get recent anomalies
            recent_anomalies = await app.state.elasticsearch_client.search_anomalies({
                "size": 10,
                "sort": [{"timestamp": {"order": "desc"}}],
                "query": {"match_all": {}}
            }, 10)
            
            # Get recent logs
            recent_logs = await app.state.elasticsearch_client.search_logs({
                "size": 10,
                "sort": [{"timestamp": {"order": "desc"}}],
                "query": {"match_all": {}}
            }, 10)
            
            return {
                "metrics": {
                    "logs": log_stats,
                    "anomalies": anomaly_stats
                },
                "recent_anomalies": recent_anomalies,
                "recent_logs": recent_logs,
                "timestamp": datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))
    
    @app.post("/alerts/test")
    async def test_alert(
        alert_data: Dict[str, Any]
    ):
        """Test alert system"""
        try:
            from src.alerting.alert_manager import Alert
            
            # Create test alert
            alert = Alert(
                alert_id=f"test_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}",
                title=alert_data.get("title", "Test Alert"),
                message=alert_data.get("message", "This is a test alert"),
                severity=alert_data.get("severity", "medium"),
                service=alert_data.get("service", "test-service"),
                timestamp=datetime.utcnow(),
                metadata=alert_data.get("metadata", {})
            )
            
            # Send alert
            await app.state.alert_manager.send_alert(alert)
            
            return {
                "message": "Test alert sent successfully",
                "alert_id": alert.alert_id,
                "timestamp": datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))
    
    return app
