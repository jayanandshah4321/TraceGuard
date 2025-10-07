"""
Flink Stream Processor
Handles real-time stream processing of telemetry data
"""

import asyncio
import json
import logging
from datetime import datetime
from typing import Dict, Any, List, Optional
from dataclasses import dataclass

from kafka import KafkaConsumer, KafkaProducer
from loguru import logger

from src.config.settings import Settings


@dataclass
class StreamEvent:
    """Stream processing event"""
    timestamp: datetime
    event_type: str
    data: Dict[str, Any]
    metadata: Dict[str, Any] = None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for serialization"""
        return {
            "timestamp": self.timestamp.isoformat(),
            "event_type": self.event_type,
            "data": self.data,
            "metadata": self.metadata or {}
        }


class FlinkStreamProcessor:
    """Flink-based stream processor for real-time telemetry processing"""
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self.kafka_consumer: Optional[KafkaConsumer] = None
        self.kafka_producer: Optional[KafkaProducer] = None
        self.running = False
        self.processed_count = 0
        self.anomaly_count = 0
        
    async def initialize(self):
        """Initialize Flink stream processor"""
        try:
            # Initialize Kafka consumer
            self.kafka_consumer = KafkaConsumer(
                self.settings.kafka_topic_logs,
                bootstrap_servers=self.settings.kafka_bootstrap_servers,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                key_deserializer=lambda m: m.decode('utf-8') if m else None,
                group_id='flink-processor',
                auto_offset_reset='latest',
                enable_auto_commit=True,
                auto_commit_interval_ms=1000
            )
            
            # Initialize Kafka producer for anomalies
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=self.settings.kafka_bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all',
                retries=3
            )
            
            logger.info("Flink stream processor initialized")
            
        except Exception as e:
            logger.error(f"Failed to initialize Flink processor: {e}")
            raise
    
    async def start(self):
        """Start the stream processor"""
        self.running = True
        logger.info("Starting Flink stream processor...")
        
        # Start processing tasks
        tasks = [
            asyncio.create_task(self._process_stream()),
            asyncio.create_task(self._metrics_reporter())
        ]
        
        await asyncio.gather(*tasks)
    
    async def _process_stream(self):
        """Process incoming stream data"""
        while self.running:
            try:
                # Poll for messages
                message_batch = self.kafka_consumer.poll(timeout_ms=1000)
                
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        await self._process_message(message)
                
            except Exception as e:
                logger.error(f"Error processing stream: {e}")
                await asyncio.sleep(5)
    
    async def _process_message(self, message):
        """Process individual message"""
        try:
            self.processed_count += 1
            
            # Extract log data
            log_data = message.value
            timestamp = datetime.fromisoformat(log_data.get('timestamp', datetime.utcnow().isoformat()))
            
            # Create stream event
            event = StreamEvent(
                timestamp=timestamp,
                event_type="log_entry",
                data=log_data,
                metadata={
                    "topic": message.topic,
                    "partition": message.partition,
                    "offset": message.offset
                }
            )
            
            # Process the event
            processed_event = await self._transform_event(event)
            
            # Check for anomalies
            is_anomaly = await self._detect_anomaly(processed_event)
            
            if is_anomaly:
                await self._handle_anomaly(processed_event)
            
            # Forward to next stage
            await self._forward_event(processed_event)
            
        except Exception as e:
            logger.error(f"Error processing message: {e}")
    
    async def _transform_event(self, event: StreamEvent) -> StreamEvent:
        """Transform the event for processing"""
        try:
            # Extract features for ML processing
            features = self._extract_features(event.data)
            
            # Add features to event data
            event.data['features'] = features
            event.data['processed_at'] = datetime.utcnow().isoformat()
            
            return event
            
        except Exception as e:
            logger.error(f"Error transforming event: {e}")
            return event
    
    def _extract_features(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Extract features from log data for ML processing"""
        features = {}
        
        # Text-based features
        message = data.get('message', '')
        features['message_length'] = len(message)
        features['word_count'] = len(message.split())
        features['has_error'] = any(keyword in message.lower() for keyword in ['error', 'exception', 'failed', 'fatal'])
        features['has_warning'] = any(keyword in message.lower() for keyword in ['warning', 'warn', 'caution'])
        
        # Level-based features
        level = data.get('level', 'INFO')
        level_mapping = {'DEBUG': 0, 'INFO': 1, 'WARNING': 2, 'ERROR': 3, 'CRITICAL': 4}
        features['level_numeric'] = level_mapping.get(level, 1)
        
        # Time-based features
        timestamp = datetime.fromisoformat(data.get('timestamp', datetime.utcnow().isoformat()))
        features['hour'] = timestamp.hour
        features['day_of_week'] = timestamp.weekday()
        features['is_weekend'] = timestamp.weekday() >= 5
        
        # Service-based features
        service = data.get('service', 'unknown')
        features['service_hash'] = hash(service) % 1000  # Simple hashing
        
        return features
    
    async def _detect_anomaly(self, event: StreamEvent) -> bool:
        """Detect if the event is anomalous"""
        try:
            features = event.data.get('features', {})
            
            # Simple rule-based anomaly detection
            # In a real implementation, this would use trained ML models
            
            # Check for error patterns
            if features.get('has_error', False):
                return True
            
            # Check for unusual message length
            message_length = features.get('message_length', 0)
            if message_length > 1000:  # Very long messages might be anomalous
                return True
            
            # Check for unusual timing
            hour = features.get('hour', 12)
            if hour < 6 or hour > 22:  # Unusual hours
                return True
            
            # Check for high error rate (simplified)
            if features.get('level_numeric', 1) >= 3:  # ERROR or CRITICAL
                return True
            
            return False
            
        except Exception as e:
            logger.error(f"Error detecting anomaly: {e}")
            return False
    
    async def _handle_anomaly(self, event: StreamEvent):
        """Handle detected anomaly"""
        try:
            self.anomaly_count += 1
            
            # Create anomaly event
            anomaly_event = StreamEvent(
                timestamp=datetime.utcnow(),
                event_type="anomaly_detected",
                data={
                    "original_event": event.to_dict(),
                    "anomaly_score": 0.8,  # Placeholder score
                    "detection_method": "rule_based",
                    "severity": "medium"
                },
                metadata={
                    "processor": "flink",
                    "anomaly_id": f"anomaly_{self.anomaly_count}"
                }
            )
            
            # Send to anomalies topic
            await self._send_anomaly(anomaly_event)
            
            logger.warning(f"Anomaly detected: {anomaly_event.data}")
            
        except Exception as e:
            logger.error(f"Error handling anomaly: {e}")
    
    async def _send_anomaly(self, anomaly_event: StreamEvent):
        """Send anomaly event to Kafka"""
        try:
            if self.kafka_producer:
                future = self.kafka_producer.send(
                    self.settings.kafka_topic_anomalies,
                    key="anomaly",
                    value=anomaly_event.to_dict()
                )
                
                record_metadata = future.get(timeout=10)
                logger.debug(f"Anomaly sent to Kafka: {record_metadata}")
                
        except Exception as e:
            logger.error(f"Failed to send anomaly to Kafka: {e}")
    
    async def _forward_event(self, event: StreamEvent):
        """Forward processed event to next stage"""
        try:
            # In a real implementation, this would forward to Elasticsearch
            # For now, we'll just log the forwarding
            logger.debug(f"Forwarding event: {event.event_type}")
            
        except Exception as e:
            logger.error(f"Error forwarding event: {e}")
    
    async def _metrics_reporter(self):
        """Report processing metrics"""
        while self.running:
            try:
                logger.info(f"Flink processor metrics - Processed: {self.processed_count}, Anomalies: {self.anomaly_count}")
                await asyncio.sleep(60)  # Report every minute
                
            except Exception as e:
                logger.error(f"Error in metrics reporter: {e}")
                await asyncio.sleep(10)
    
    async def shutdown(self):
        """Shutdown the stream processor"""
        logger.info("Shutting down Flink stream processor...")
        self.running = False
        
        try:
            if self.kafka_consumer:
                self.kafka_consumer.close()
            
            if self.kafka_producer:
                self.kafka_producer.flush(timeout=10)
                self.kafka_producer.close(timeout=10)
            
            logger.info("Flink stream processor shutdown complete")
            
        except Exception as e:
            logger.error(f"Error during processor shutdown: {e}")
