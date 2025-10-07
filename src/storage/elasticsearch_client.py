"""
Elasticsearch Client
Handles data storage, indexing, and search operations
"""

import asyncio
import json
from datetime import datetime
from typing import Dict, Any, List, Optional
from dataclasses import dataclass

from elasticsearch import Elasticsearch, AsyncElasticsearch
from elasticsearch_dsl import Document, Text, Keyword, Date, Float, Integer, Boolean
from elasticsearch_dsl.connections import connections
from loguru import logger

from src.config.settings import Settings


@dataclass
class LogDocument:
    """Elasticsearch log document structure"""
    timestamp: datetime
    level: str
    message: str
    service: str
    trace_id: Optional[str] = None
    span_id: Optional[str] = None
    attributes: Dict[str, Any] = None
    features: Dict[str, Any] = None
    anomaly_score: Optional[float] = None
    is_anomaly: Optional[bool] = None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for indexing"""
        return {
            "timestamp": self.timestamp,
            "level": self.level,
            "message": self.message,
            "service": self.service,
            "trace_id": self.trace_id,
            "span_id": self.span_id,
            "attributes": self.attributes or {},
            "features": self.features or {},
            "anomaly_score": self.anomaly_score,
            "is_anomaly": self.is_anomaly
        }


class LogIndex(Document):
    """Elasticsearch document mapping for logs"""
    timestamp = Date()
    level = Keyword()
    message = Text(analyzer='standard')
    service = Keyword()
    trace_id = Keyword()
    span_id = Keyword()
    attributes = Text()
    features = Text()
    anomaly_score = Float()
    is_anomaly = Boolean()
    
    class Index:
        name = 'traceguard-logs'
        settings = {
            'number_of_shards': 1,
            'number_of_replicas': 0
        }


class AnomalyIndex(Document):
    """Elasticsearch document mapping for anomalies"""
    timestamp = Date()
    anomaly_id = Keyword()
    anomaly_score = Float()
    model_used = Keyword()
    confidence = Float()
    explanation = Text()
    original_event = Text()
    severity = Keyword()
    
    class Index:
        name = 'traceguard-anomalies'
        settings = {
            'number_of_shards': 1,
            'number_of_replicas': 0
        }


class ElasticsearchClient:
    """Elasticsearch client for data storage and retrieval"""
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self.client: Optional[AsyncElasticsearch] = None
        self.running = False
        
    async def initialize(self):
        """Initialize Elasticsearch client"""
        try:
            # Create Elasticsearch client
            self.client = AsyncElasticsearch(
                hosts=[self.settings.elasticsearch_host],
                timeout=30,
                max_retries=3,
                retry_on_timeout=True
            )
            
            # Test connection
            await self.client.ping()
            
            # Create indices
            await self._create_indices()
            
            logger.info("Elasticsearch client initialized")
            
        except Exception as e:
            logger.error(f"Failed to initialize Elasticsearch client: {e}")
            raise
    
    async def _create_indices(self):
        """Create Elasticsearch indices with proper mappings"""
        try:
            # Create logs index
            if not await self.client.indices.exists(index=self.settings.elasticsearch_index_logs):
                await LogIndex.init()
                logger.info(f"Created index: {self.settings.elasticsearch_index_logs}")
            
            # Create anomalies index
            if not await self.client.indices.exists(index=self.settings.elasticsearch_index_anomalies):
                await AnomalyIndex.init()
                logger.info(f"Created index: {self.settings.elasticsearch_index_anomalies}")
            
        except Exception as e:
            logger.error(f"Error creating indices: {e}")
            raise
    
    async def start(self):
        """Start the Elasticsearch client"""
        self.running = True
        logger.info("Starting Elasticsearch client...")
        
        # Start background tasks
        tasks = [
            asyncio.create_task(self._health_check()),
            asyncio.create_task(self._index_optimization())
        ]
        
        await asyncio.gather(*tasks)
    
    async def _health_check(self):
        """Periodic health check"""
        while self.running:
            try:
                if self.client:
                    health = await self.client.cluster.health()
                    logger.debug(f"Elasticsearch health: {health['status']}")
                
                await asyncio.sleep(30)
                
            except Exception as e:
                logger.error(f"Elasticsearch health check failed: {e}")
                await asyncio.sleep(10)
    
    async def _index_optimization(self):
        """Periodic index optimization"""
        while self.running:
            try:
                # Force merge indices to optimize storage
                await self.client.indices.forcemerge(
                    index=f"{self.settings.elasticsearch_index_logs}, {self.settings.elasticsearch_index_anomalies}",
                    max_num_segments=1
                )
                
                logger.debug("Index optimization completed")
                await asyncio.sleep(3600)  # Optimize every hour
                
            except Exception as e:
                logger.error(f"Index optimization failed: {e}")
                await asyncio.sleep(60)
    
    async def index_log(self, log_doc: LogDocument) -> bool:
        """Index a log document"""
        try:
            if not self.client:
                return False
            
            # Index the document
            response = await self.client.index(
                index=self.settings.elasticsearch_index_logs,
                body=log_doc.to_dict(),
                refresh=True
            )
            
            logger.debug(f"Indexed log document: {response['_id']}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to index log document: {e}")
            return False
    
    async def index_anomaly(self, anomaly_data: Dict[str, Any]) -> bool:
        """Index an anomaly document"""
        try:
            if not self.client:
                return False
            
            # Add timestamp if not present
            if 'timestamp' not in anomaly_data:
                anomaly_data['timestamp'] = datetime.utcnow()
            
            # Index the document
            response = await self.client.index(
                index=self.settings.elasticsearch_index_anomalies,
                body=anomaly_data,
                refresh=True
            )
            
            logger.debug(f"Indexed anomaly document: {response['_id']}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to index anomaly document: {e}")
            return False
    
    async def search_logs(self, query: Dict[str, Any], size: int = 100) -> List[Dict[str, Any]]:
        """Search log documents"""
        try:
            if not self.client:
                return []
            
            response = await self.client.search(
                index=self.settings.elasticsearch_index_logs,
                body=query,
                size=size
            )
            
            return [hit['_source'] for hit in response['hits']['hits']]
            
        except Exception as e:
            logger.error(f"Failed to search logs: {e}")
            return []
    
    async def search_anomalies(self, query: Dict[str, Any], size: int = 100) -> List[Dict[str, Any]]:
        """Search anomaly documents"""
        try:
            if not self.client:
                return []
            
            response = await self.client.search(
                index=self.settings.elasticsearch_index_anomalies,
                body=query,
                size=size
            )
            
            return [hit['_source'] for hit in response['hits']['hits']]
            
        except Exception as e:
            logger.error(f"Failed to search anomalies: {e}")
            return []
    
    async def get_anomaly_stats(self, time_range: str = "1h") -> Dict[str, Any]:
        """Get anomaly statistics"""
        try:
            if not self.client:
                return {}
            
            # Build aggregation query
            query = {
                "size": 0,
                "query": {
                    "range": {
                        "timestamp": {
                            "gte": f"now-{time_range}"
                        }
                    }
                },
                "aggs": {
                    "total_anomalies": {
                        "value_count": {
                            "field": "anomaly_id"
                        }
                    },
                    "avg_score": {
                        "avg": {
                            "field": "anomaly_score"
                        }
                    },
                    "by_severity": {
                        "terms": {
                            "field": "severity"
                        }
                    },
                    "by_model": {
                        "terms": {
                            "field": "model_used"
                        }
                    }
                }
            }
            
            response = await self.client.search(
                index=self.settings.elasticsearch_index_anomalies,
                body=query
            )
            
            aggs = response['aggregations']
            return {
                "total_anomalies": aggs['total_anomalies']['value'],
                "avg_score": aggs['avg_score']['value'],
                "by_severity": {bucket['key']: bucket['doc_count'] for bucket in aggs['by_severity']['buckets']},
                "by_model": {bucket['key']: bucket['doc_count'] for bucket in aggs['by_model']['buckets']}
            }
            
        except Exception as e:
            logger.error(f"Failed to get anomaly stats: {e}")
            return {}
    
    async def get_log_stats(self, time_range: str = "1h") -> Dict[str, Any]:
        """Get log statistics"""
        try:
            if not self.client:
                return {}
            
            # Build aggregation query
            query = {
                "size": 0,
                "query": {
                    "range": {
                        "timestamp": {
                            "gte": f"now-{time_range}"
                        }
                    }
                },
                "aggs": {
                    "total_logs": {
                        "value_count": {
                            "field": "service"
                        }
                    },
                    "by_level": {
                        "terms": {
                            "field": "level"
                        }
                    },
                    "by_service": {
                        "terms": {
                            "field": "service"
                        }
                    },
                    "anomaly_rate": {
                        "filter": {
                            "term": {
                                "is_anomaly": True
                            }
                        }
                    }
                }
            }
            
            response = await self.client.search(
                index=self.settings.elasticsearch_index_logs,
                body=query
            )
            
            aggs = response['aggregations']
            total_logs = aggs['total_logs']['value']
            anomaly_count = aggs['anomaly_rate']['doc_count']
            
            return {
                "total_logs": total_logs,
                "anomaly_count": anomaly_count,
                "anomaly_rate": anomaly_count / total_logs if total_logs > 0 else 0,
                "by_level": {bucket['key']: bucket['doc_count'] for bucket in aggs['by_level']['buckets']},
                "by_service": {bucket['key']: bucket['doc_count'] for bucket in aggs['by_service']['buckets']}
            }
            
        except Exception as e:
            logger.error(f"Failed to get log stats: {e}")
            return {}
    
    async def create_kibana_dashboard(self) -> bool:
        """Create Kibana dashboard configuration"""
        try:
            # This would typically be done through Kibana API
            # For now, we'll just log the dashboard creation
            logger.info("Kibana dashboard configuration would be created here")
            logger.info("Dashboard would include:")
            logger.info("- Log volume over time")
            logger.info("- Anomaly detection rate")
            logger.info("- Service breakdown")
            logger.info("- Error rate trends")
            logger.info("- ML model performance")
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to create Kibana dashboard: {e}")
            return False
    
    async def shutdown(self):
        """Shutdown the Elasticsearch client"""
        logger.info("Shutting down Elasticsearch client...")
        self.running = False
        
        try:
            if self.client:
                await self.client.close()
            
            logger.info("Elasticsearch client shutdown complete")
            
        except Exception as e:
            logger.error(f"Error during Elasticsearch client shutdown: {e}")
