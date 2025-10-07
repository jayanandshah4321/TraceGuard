"""
TraceGuard Configuration Settings
Centralized configuration management for all components
"""

import os
from typing import Optional
from pydantic import BaseSettings, Field


class Settings(BaseSettings):
    """TraceGuard application settings"""
    
    # OpenTelemetry Configuration
    otel_exporter_otlp_endpoint: str = Field(
        default="http://localhost:4317",
        env="OTEL_EXPORTER_OTLP_ENDPOINT"
    )
    otel_service_name: str = Field(
        default="traceguard",
        env="OTEL_SERVICE_NAME"
    )
    otel_resource_attributes: str = Field(
        default="service.name=traceguard,service.version=1.0.0",
        env="OTEL_RESOURCE_ATTRIBUTES"
    )
    
    # Kafka Configuration
    kafka_bootstrap_servers: str = Field(
        default="localhost:9092",
        env="KAFKA_BOOTSTRAP_SERVERS"
    )
    kafka_topic_logs: str = Field(
        default="traceguard-logs",
        env="KAFKA_TOPIC_LOGS"
    )
    kafka_topic_anomalies: str = Field(
        default="traceguard-anomalies",
        env="KAFKA_TOPIC_ANOMALIES"
    )
    kafka_topic_alerts: str = Field(
        default="traceguard-alerts",
        env="KAFKA_TOPIC_ALERTS"
    )
    
    # Elasticsearch Configuration
    elasticsearch_host: str = Field(
        default="localhost:9200",
        env="ELASTICSEARCH_HOST"
    )
    elasticsearch_index_logs: str = Field(
        default="traceguard-logs",
        env="ELASTICSEARCH_INDEX_LOGS"
    )
    elasticsearch_index_anomalies: str = Field(
        default="traceguard-anomalies",
        env="ELASTICSEARCH_INDEX_ANOMALIES"
    )
    
    # ML Model Configuration
    ml_model_path: str = Field(
        default="./models",
        env="ML_MODEL_PATH"
    )
    isolation_forest_contamination: float = Field(
        default=0.1,
        env="ISOLATION_FOREST_CONTAMINATION"
    )
    lstm_sequence_length: int = Field(
        default=100,
        env="LSTM_SEQUENCE_LENGTH"
    )
    prophet_change_point_prior_scale: float = Field(
        default=0.05,
        env="PROPHET_CHANGE_POINT_PRIOR_SCALE"
    )
    
    # LLM Configuration
    openai_api_key: Optional[str] = Field(
        default=None,
        env="OPENAI_API_KEY"
    )
    llm_model: str = Field(
        default="gpt-3.5-turbo",
        env="LLM_MODEL"
    )
    llm_max_tokens: int = Field(
        default=1000,
        env="LLM_MAX_TOKENS"
    )
    
    # Alerting Configuration
    pagerduty_api_key: Optional[str] = Field(
        default=None,
        env="PAGERDUTY_API_KEY"
    )
    pagerduty_integration_key: Optional[str] = Field(
        default=None,
        env="PAGERDUTY_INTEGRATION_KEY"
    )
    slack_webhook_url: Optional[str] = Field(
        default=None,
        env="SLACK_WEBHOOK_URL"
    )
    email_smtp_host: str = Field(
        default="smtp.gmail.com",
        env="EMAIL_SMTP_HOST"
    )
    email_smtp_port: int = Field(
        default=587,
        env="EMAIL_SMTP_PORT"
    )
    email_username: Optional[str] = Field(
        default=None,
        env="EMAIL_USERNAME"
    )
    email_password: Optional[str] = Field(
        default=None,
        env="EMAIL_PASSWORD"
    )
    
    # API Configuration
    api_host: str = Field(
        default="0.0.0.0",
        env="API_HOST"
    )
    api_port: int = Field(
        default=8000,
        env="API_PORT"
    )
    api_debug: bool = Field(
        default=True,
        env="API_DEBUG"
    )
    
    # Database Configuration
    database_url: str = Field(
        default="postgresql://traceguard:traceguard@localhost:5432/traceguard",
        env="DATABASE_URL"
    )
    redis_url: str = Field(
        default="redis://localhost:6379",
        env="REDIS_URL"
    )
    
    # Logging Configuration
    log_level: str = Field(
        default="INFO",
        env="LOG_LEVEL"
    )
    log_format: str = Field(
        default="json",
        env="LOG_FORMAT"
    )
    
    class Config:
        env_file = "config.env.example"
        case_sensitive = False
