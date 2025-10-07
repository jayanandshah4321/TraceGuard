"""
Alert Manager
Handles alerting through PagerDuty, Email, and Slack
"""

import asyncio
import json
import smtplib
from datetime import datetime
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from typing import Dict, Any, List, Optional
from dataclasses import dataclass

import aiohttp
from loguru import logger

from src.config.settings import Settings


@dataclass
class Alert:
    """Alert data structure"""
    alert_id: str
    title: str
    message: str
    severity: str
    service: str
    timestamp: datetime
    metadata: Dict[str, Any] = None
    channels: List[str] = None
    
    def __post_init__(self):
        if self.metadata is None:
            self.metadata = {}
        if self.channels is None:
            self.channels = []
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for serialization"""
        return {
            "alert_id": self.alert_id,
            "title": self.title,
            "message": self.message,
            "severity": self.severity,
            "service": self.service,
            "timestamp": self.timestamp.isoformat(),
            "metadata": self.metadata,
            "channels": self.channels
        }


class AlertManager:
    """Centralized alert management system"""
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self.running = False
        self.alert_queue: List[Alert] = []
        self.alert_history: List[Alert] = []
        
        # Initialize notifiers
        self.pagerduty_notifier = PagerDutyNotifier(settings)
        self.email_notifier = EmailNotifier(settings)
        self.slack_notifier = SlackNotifier(settings)
        
    async def initialize(self):
        """Initialize alert manager"""
        try:
            # Initialize notifiers
            await self.pagerduty_notifier.initialize()
            await self.email_notifier.initialize()
            await self.slack_notifier.initialize()
            
            logger.info("Alert manager initialized")
            
        except Exception as e:
            logger.error(f"Failed to initialize alert manager: {e}")
            raise
    
    async def start(self):
        """Start the alert manager"""
        self.running = True
        logger.info("Starting alert manager...")
        
        # Start background tasks
        tasks = [
            asyncio.create_task(self._process_alerts()),
            asyncio.create_task(self._cleanup_history())
        ]
        
        await asyncio.gather(*tasks)
    
    async def _process_alerts(self):
        """Process queued alerts"""
        while self.running:
            try:
                if self.alert_queue:
                    alert = self.alert_queue.pop(0)
                    await self._send_alert(alert)
                    self.alert_history.append(alert)
                
                await asyncio.sleep(1)
                
            except Exception as e:
                logger.error(f"Error processing alerts: {e}")
                await asyncio.sleep(5)
    
    async def _cleanup_history(self):
        """Clean up old alert history"""
        while self.running:
            try:
                # Keep only last 1000 alerts
                if len(self.alert_history) > 1000:
                    self.alert_history = self.alert_history[-500:]
                
                await asyncio.sleep(3600)  # Clean up every hour
                
            except Exception as e:
                logger.error(f"Error cleaning up alert history: {e}")
                await asyncio.sleep(60)
    
    async def send_alert(self, alert: Alert):
        """Send an alert"""
        try:
            # Add to queue
            self.alert_queue.append(alert)
            logger.info(f"Alert queued: {alert.alert_id}")
            
        except Exception as e:
            logger.error(f"Failed to queue alert: {e}")
    
    async def _send_alert(self, alert: Alert):
        """Send alert through configured channels"""
        try:
            # Determine channels based on severity
            channels = self._determine_channels(alert)
            
            # Send through each channel
            tasks = []
            
            if "pagerduty" in channels:
                tasks.append(self.pagerduty_notifier.send_alert(alert))
            
            if "email" in channels:
                tasks.append(self.email_notifier.send_alert(alert))
            
            if "slack" in channels:
                tasks.append(self.slack_notifier.send_alert(alert))
            
            # Wait for all notifications to complete
            if tasks:
                results = await asyncio.gather(*tasks, return_exceptions=True)
                
                # Log results
                for i, result in enumerate(results):
                    if isinstance(result, Exception):
                        logger.error(f"Alert notification failed: {result}")
                    else:
                        logger.info(f"Alert notification sent successfully")
            
            logger.info(f"Alert {alert.alert_id} sent through {len(channels)} channels")
            
        except Exception as e:
            logger.error(f"Failed to send alert: {e}")
    
    def _determine_channels(self, alert: Alert) -> List[str]:
        """Determine which channels to use based on alert severity"""
        channels = []
        
        # Always send to Slack for visibility
        channels.append("slack")
        
        # Send to email for medium+ severity
        if alert.severity in ["medium", "high", "critical"]:
            channels.append("email")
        
        # Send to PagerDuty for high+ severity
        if alert.severity in ["high", "critical"]:
            channels.append("pagerduty")
        
        return channels
    
    async def create_anomaly_alert(self, anomaly_data: Dict[str, Any]) -> Alert:
        """Create alert from anomaly data"""
        try:
            alert_id = f"anomaly_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}"
            
            # Extract information from anomaly data
            original_event = anomaly_data.get("original_event", {})
            data = original_event.get("data", {})
            
            service = data.get("service", "unknown")
            message = data.get("message", "Anomaly detected")
            level = data.get("level", "INFO")
            
            # Determine severity
            severity = self._determine_severity(anomaly_data)
            
            # Create alert
            alert = Alert(
                alert_id=alert_id,
                title=f"Anomaly Detected in {service}",
                message=f"Anomaly detected in {service}: {message}",
                severity=severity,
                service=service,
                timestamp=datetime.utcnow(),
                metadata={
                    "anomaly_score": anomaly_data.get("anomaly_score", 0),
                    "model_used": anomaly_data.get("model_used", "unknown"),
                    "original_level": level,
                    "explanation": anomaly_data.get("explanation", "")
                }
            )
            
            return alert
            
        except Exception as e:
            logger.error(f"Failed to create anomaly alert: {e}")
            raise
    
    def _determine_severity(self, anomaly_data: Dict[str, Any]) -> str:
        """Determine alert severity from anomaly data"""
        try:
            anomaly_score = anomaly_data.get("anomaly_score", 0)
            original_level = anomaly_data.get("original_event", {}).get("data", {}).get("level", "INFO")
            
            # High anomaly score or error level = high severity
            if anomaly_score > 0.8 or original_level in ["ERROR", "CRITICAL"]:
                return "high"
            
            # Medium anomaly score or warning level = medium severity
            elif anomaly_score > 0.5 or original_level == "WARNING":
                return "medium"
            
            # Low anomaly score = low severity
            else:
                return "low"
                
        except Exception as e:
            logger.error(f"Error determining severity: {e}")
            return "medium"
    
    async def shutdown(self):
        """Shutdown the alert manager"""
        logger.info("Shutting down alert manager...")
        self.running = False
        
        try:
            # Process remaining alerts
            while self.alert_queue:
                alert = self.alert_queue.pop(0)
                await self._send_alert(alert)
            
            logger.info("Alert manager shutdown complete")
            
        except Exception as e:
            logger.error(f"Error during alert manager shutdown: {e}")


class PagerDutyNotifier:
    """PagerDuty notification handler"""
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self.api_key = settings.pagerduty_api_key
        self.integration_key = settings.pagerduty_integration_key
        
    async def initialize(self):
        """Initialize PagerDuty notifier"""
        if not self.api_key or not self.integration_key:
            logger.warning("PagerDuty credentials not provided")
            return
        
        logger.info("PagerDuty notifier initialized")
    
    async def send_alert(self, alert: Alert) -> bool:
        """Send alert to PagerDuty"""
        try:
            if not self.api_key or not self.integration_key:
                logger.warning("PagerDuty credentials not configured")
                return False
            
            # Prepare PagerDuty payload
            payload = {
                "routing_key": self.integration_key,
                "event_action": "trigger",
                "dedup_key": alert.alert_id,
                "payload": {
                    "summary": alert.title,
                    "source": alert.service,
                    "severity": alert.severity,
                    "custom_details": alert.metadata
                }
            }
            
            # Send to PagerDuty
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    "https://events.pagerduty.com/v2/enqueue",
                    json=payload,
                    headers={"Authorization": f"Token token={self.api_key}"}
                ) as response:
                    if response.status == 202:
                        logger.info(f"PagerDuty alert sent: {alert.alert_id}")
                        return True
                    else:
                        logger.error(f"PagerDuty alert failed: {response.status}")
                        return False
            
        except Exception as e:
            logger.error(f"Failed to send PagerDuty alert: {e}")
            return False


class EmailNotifier:
    """Email notification handler"""
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self.smtp_host = settings.email_smtp_host
        self.smtp_port = settings.email_smtp_port
        self.username = settings.email_username
        self.password = settings.email_password
        
    async def initialize(self):
        """Initialize email notifier"""
        if not self.username or not self.password:
            logger.warning("Email credentials not provided")
            return
        
        logger.info("Email notifier initialized")
    
    async def send_alert(self, alert: Alert) -> bool:
        """Send alert via email"""
        try:
            if not self.username or not self.password:
                logger.warning("Email credentials not configured")
                return False
            
            # Create email message
            msg = MIMEMultipart()
            msg['From'] = self.username
            msg['To'] = self.username  # Send to self for demo
            msg['Subject'] = f"[{alert.severity.upper()}] {alert.title}"
            
            # Create email body
            body = f"""
            Alert ID: {alert.alert_id}
            Service: {alert.service}
            Severity: {alert.severity}
            Timestamp: {alert.timestamp}
            
            Message:
            {alert.message}
            
            Metadata:
            {json.dumps(alert.metadata, indent=2)}
            """
            
            msg.attach(MIMEText(body, 'plain'))
            
            # Send email
            with smtplib.SMTP(self.smtp_host, self.smtp_port) as server:
                server.starttls()
                server.login(self.username, self.password)
                server.send_message(msg)
            
            logger.info(f"Email alert sent: {alert.alert_id}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to send email alert: {e}")
            return False


class SlackNotifier:
    """Slack notification handler"""
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self.webhook_url = settings.slack_webhook_url
        
    async def initialize(self):
        """Initialize Slack notifier"""
        if not self.webhook_url:
            logger.warning("Slack webhook URL not provided")
            return
        
        logger.info("Slack notifier initialized")
    
    async def send_alert(self, alert: Alert) -> bool:
        """Send alert to Slack"""
        try:
            if not self.webhook_url:
                logger.warning("Slack webhook URL not configured")
                return False
            
            # Prepare Slack payload
            color_map = {
                "low": "#36a64f",      # Green
                "medium": "#ff9500",   # Orange
                "high": "#ff0000",     # Red
                "critical": "#8b0000"  # Dark red
            }
            
            payload = {
                "attachments": [
                    {
                        "color": color_map.get(alert.severity, "#36a64f"),
                        "title": alert.title,
                        "text": alert.message,
                        "fields": [
                            {
                                "title": "Alert ID",
                                "value": alert.alert_id,
                                "short": True
                            },
                            {
                                "title": "Service",
                                "value": alert.service,
                                "short": True
                            },
                            {
                                "title": "Severity",
                                "value": alert.severity.upper(),
                                "short": True
                            },
                            {
                                "title": "Timestamp",
                                "value": alert.timestamp.strftime("%Y-%m-%d %H:%M:%S UTC"),
                                "short": True
                            }
                        ],
                        "footer": "TraceGuard Alert System",
                        "ts": int(alert.timestamp.timestamp())
                    }
                ]
            }
            
            # Send to Slack
            async with aiohttp.ClientSession() as session:
                async with session.post(self.webhook_url, json=payload) as response:
                    if response.status == 200:
                        logger.info(f"Slack alert sent: {alert.alert_id}")
                        return True
                    else:
                        logger.error(f"Slack alert failed: {response.status}")
                        return False
            
        except Exception as e:
            logger.error(f"Failed to send Slack alert: {e}")
            return False
