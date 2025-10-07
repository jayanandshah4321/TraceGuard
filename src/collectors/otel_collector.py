"""
OpenTelemetry Collector
Handles log collection, processing, and forwarding to Kafka
"""

import asyncio
import json
import logging
from datetime import datetime
from typing import Dict, Any, Optional, List
from dataclasses import dataclass

from opentelemetry import trace
from opentelemetry import logs
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.exporter.otlp.proto.grpc.logs_exporter import OTLPLogExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.logs import LoggerProvider, LoggingHandler
from opentelemetry.sdk.logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.resources import Resource
from opentelemetry.instrumentation.logging import LoggingInstrumentor
from kafka import KafkaProducer
from loguru import logger

from src.config.settings import Settings


@dataclass
class LogEntry:
    """Structured log entry"""
    timestamp: datetime
    level: str
    message: str
    service: str
    trace_id: Optional[str] = None
    span_id: Optional[str] = None
    attributes: Dict[str, Any] = None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for serialization"""
        return {
            "timestamp": self.timestamp.isoformat(),
            "level": self.level,
            "message": self.message,
            "service": self.service,
            "trace_id": self.trace_id,
            "span_id": self.span_id,
            "attributes": self.attributes or {}
        }


class OpenTelemetryCollector:
    """OpenTelemetry collector for log aggregation and forwarding"""
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self.tracer = None
        self.logger = None
        self.kafka_producer: Optional[KafkaProducer] = None
        self.running = False
        
    async def initialize(self):
        """Initialize OpenTelemetry components"""
        try:
            # Create resource
            resource = Resource.create({
                "service.name": self.settings.otel_service_name,
                "service.version": "1.0.0"
            })
            
            # Initialize tracing
            trace.set_tracer_provider(TracerProvider(resource=resource))
            self.tracer = trace.get_tracer(__name__)
            
            # Initialize logging
            logs.set_logger_provider(LoggerProvider(resource=resource))
            self.logger = logs.get_logger(__name__)
            
            # Set up exporters
            await self._setup_exporters()
            
            # Initialize Kafka producer
            await self._setup_kafka()
            
            # Set up log instrumentation
            LoggingInstrumentor().instrument()
            
            logger.info("OpenTelemetry collector initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize OpenTelemetry collector: {e}")
            raise
    
    async def _setup_exporters(self):
        """Set up OTLP exporters"""
        try:
            # Trace exporter
            trace_exporter = OTLPSpanExporter(endpoint=self.settings.otel_exporter_otlp_endpoint)
            span_processor = BatchSpanProcessor(trace_exporter)
            trace.get_tracer_provider().add_span_processor(span_processor)
            
            # Log exporter
            log_exporter = OTLPLogExporter(endpoint=self.settings.otel_exporter_otlp_endpoint)
            log_processor = BatchLogRecordProcessor(log_exporter)
            logs.get_logger_provider().add_log_record_processor(log_processor)
            
            logger.info("OTLP exporters configured")
            
        except Exception as e:
            logger.error(f"Failed to setup exporters: {e}")
            raise
    
    async def _setup_kafka(self):
        """Initialize Kafka producer"""
        try:
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=self.settings.kafka_bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all',
                retries=3,
                retry_backoff_ms=1000
            )
            logger.info("Kafka producer initialized")
            
        except Exception as e:
            logger.error(f"Failed to setup Kafka producer: {e}")
            raise
    
    async def start(self):
        """Start the collector service"""
        self.running = True
        logger.info("Starting OpenTelemetry collector...")
        
        # Start background tasks
        tasks = [
            asyncio.create_task(self._log_processor()),
            asyncio.create_task(self._health_check())
        ]
        
        await asyncio.gather(*tasks)
    
    async def _log_processor(self):
        """Process and forward logs to Kafka"""
        while self.running:
            try:
                # In a real implementation, this would process logs from various sources
                # For now, we'll simulate log processing
                await asyncio.sleep(1)
                
                # Generate sample log entry
                log_entry = LogEntry(
                    timestamp=datetime.utcnow(),
                    level="INFO",
                    message="Sample log entry for anomaly detection",
                    service=self.settings.otel_service_name,
                    attributes={"component": "otel_collector"}
                )
                
                # Send to Kafka
                await self._send_to_kafka(log_entry)
                
            except Exception as e:
                logger.error(f"Error in log processor: {e}")
                await asyncio.sleep(5)
    
    async def _send_to_kafka(self, log_entry: LogEntry):
        """Send log entry to Kafka"""
        try:
            if self.kafka_producer:
                future = self.kafka_producer.send(
                    self.settings.kafka_topic_logs,
                    key=log_entry.service,
                    value=log_entry.to_dict()
                )
                
                # Wait for confirmation
                record_metadata = future.get(timeout=10)
                logger.debug(f"Log sent to Kafka: {record_metadata}")
                
        except Exception as e:
            logger.error(f"Failed to send log to Kafka: {e}")
    
    async def _health_check(self):
        """Periodic health check"""
        while self.running:
            try:
                # Check Kafka connectivity
                if self.kafka_producer:
                    self.kafka_producer.flush(timeout=5)
                
                logger.debug("OpenTelemetry collector health check passed")
                await asyncio.sleep(30)
                
            except Exception as e:
                logger.error(f"Health check failed: {e}")
                await asyncio.sleep(10)
    
    def collect_log(self, level: str, message: str, service: str, **attributes):
        """Collect a log entry"""
        try:
            # Get current span context
            span = trace.get_current_span()
            trace_id = format(span.get_span_context().trace_id, '032x') if span.is_recording() else None
            span_id = format(span.get_span_context().span_id, '016x') if span.is_recording() else None
            
            # Create log entry
            log_entry = LogEntry(
                timestamp=datetime.utcnow(),
                level=level,
                message=message,
                service=service,
                trace_id=trace_id,
                span_id=span_id,
                attributes=attributes
            )
            
            # Send to Kafka asynchronously
            asyncio.create_task(self._send_to_kafka(log_entry))
            
            # Also log through OpenTelemetry
            if self.logger:
                self.logger.emit(log_entry.to_dict())
            
        except Exception as e:
            logger.error(f"Failed to collect log: {e}")
    
    def create_span(self, name: str, attributes: Dict[str, Any] = None):
        """Create a new span"""
        if self.tracer:
            span = self.tracer.start_span(name)
            if attributes:
                for key, value in attributes.items():
                    span.set_attribute(key, value)
            return span
        return None
    
    async def shutdown(self):
        """Shutdown the collector"""
        logger.info("Shutting down OpenTelemetry collector...")
        self.running = False
        
        try:
            if self.kafka_producer:
                self.kafka_producer.flush(timeout=10)
                self.kafka_producer.close(timeout=10)
            
            logger.info("OpenTelemetry collector shutdown complete")
            
        except Exception as e:
            logger.error(f"Error during collector shutdown: {e}")
