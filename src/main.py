"""
TraceGuard Main Application
Entry point for the TraceGuard observability system
"""

import asyncio
import logging
from pathlib import Path
from typing import Optional

from loguru import logger
from dotenv import load_dotenv

from src.collectors.otel_collector import OpenTelemetryCollector
from src.flink.stream_processor import FlinkStreamProcessor
from src.ml.anomaly_detector import AnomalyDetector
from src.llm.insight_service import LLMInsightService
from src.alerting.alert_manager import AlertManager
from src.api.app import create_app
from src.config.settings import Settings


class TraceGuardApp:
    """Main TraceGuard application class"""
    
    def __init__(self):
        self.settings = Settings()
        self.otel_collector: Optional[OpenTelemetryCollector] = None
        self.flink_processor: Optional[FlinkStreamProcessor] = None
        self.anomaly_detector: Optional[AnomalyDetector] = None
        self.llm_service: Optional[LLMInsightService] = None
        self.alert_manager: Optional[AlertManager] = None
        self.app = None
        
    async def initialize(self):
        """Initialize all TraceGuard components"""
        logger.info("Initializing TraceGuard application...")
        
        try:
            # Initialize OpenTelemetry Collector
            self.otel_collector = OpenTelemetryCollector(self.settings)
            await self.otel_collector.initialize()
            logger.info("✓ OpenTelemetry Collector initialized")
            
            # Initialize Flink Stream Processor
            self.flink_processor = FlinkStreamProcessor(self.settings)
            await self.flink_processor.initialize()
            logger.info("✓ Flink Stream Processor initialized")
            
            # Initialize ML Anomaly Detector
            self.anomaly_detector = AnomalyDetector(self.settings)
            await self.anomaly_detector.initialize()
            logger.info("✓ ML Anomaly Detector initialized")
            
            # Initialize LLM Insight Service
            self.llm_service = LLMInsightService(self.settings)
            await self.llm_service.initialize()
            logger.info("✓ LLM Insight Service initialized")
            
            # Initialize Alert Manager
            self.alert_manager = AlertManager(self.settings)
            await self.alert_manager.initialize()
            logger.info("✓ Alert Manager initialized")
            
            # Create FastAPI application
            self.app = create_app(
                otel_collector=self.otel_collector,
                flink_processor=self.flink_processor,
                anomaly_detector=self.anomaly_detector,
                llm_service=self.llm_service,
                alert_manager=self.alert_manager
            )
            logger.info("✓ FastAPI application created")
            
            logger.info("🎉 TraceGuard application initialized successfully!")
            
        except Exception as e:
            logger.error(f"Failed to initialize TraceGuard: {e}")
            raise
    
    async def start(self):
        """Start all TraceGuard services"""
        logger.info("Starting TraceGuard services...")
        
        try:
            # Start background tasks
            tasks = []
            
            if self.otel_collector:
                tasks.append(asyncio.create_task(self.otel_collector.start()))
            
            if self.flink_processor:
                tasks.append(asyncio.create_task(self.flink_processor.start()))
            
            if self.anomaly_detector:
                tasks.append(asyncio.create_task(self.anomaly_detector.start()))
            
            if self.llm_service:
                tasks.append(asyncio.create_task(self.llm_service.start()))
            
            if self.alert_manager:
                tasks.append(asyncio.create_task(self.alert_manager.start()))
            
            # Start API server
            if self.app:
                import uvicorn
                config = uvicorn.Config(
                    app=self.app,
                    host=self.settings.api_host,
                    port=self.settings.api_port,
                    log_level="info"
                )
                server = uvicorn.Server(config)
                tasks.append(asyncio.create_task(server.serve()))
            
            # Wait for all tasks
            await asyncio.gather(*tasks)
            
        except Exception as e:
            logger.error(f"Failed to start TraceGuard services: {e}")
            raise
    
    async def shutdown(self):
        """Gracefully shutdown all services"""
        logger.info("Shutting down TraceGuard services...")
        
        try:
            if self.alert_manager:
                await self.alert_manager.shutdown()
            
            if self.llm_service:
                await self.llm_service.shutdown()
            
            if self.anomaly_detector:
                await self.anomaly_detector.shutdown()
            
            if self.flink_processor:
                await self.flink_processor.shutdown()
            
            if self.otel_collector:
                await self.otel_collector.shutdown()
            
            logger.info("✓ TraceGuard services shutdown complete")
            
        except Exception as e:
            logger.error(f"Error during shutdown: {e}")


async def main():
    """Main entry point"""
    # Load environment variables
    load_dotenv("config.env.example")
    
    # Configure logging
    logging.basicConfig(level=logging.INFO)
    logger.add("logs/traceguard.log", rotation="1 day", retention="30 days")
    
    # Create and run application
    app = TraceGuardApp()
    
    try:
        await app.initialize()
        await app.start()
    except KeyboardInterrupt:
        logger.info("Received shutdown signal")
    except Exception as e:
        logger.error(f"Application error: {e}")
    finally:
        await app.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
