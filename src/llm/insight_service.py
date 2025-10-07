"""
LLM Insight Service
Provides explainable insights and root cause analysis using Large Language Models
"""

import asyncio
import json
from datetime import datetime
from typing import Dict, Any, List, Optional
from dataclasses import dataclass

import openai
from loguru import logger

from src.config.settings import Settings


@dataclass
class Insight:
    """LLM-generated insight"""
    insight_type: str
    title: str
    description: str
    confidence: float
    recommendations: List[str]
    root_cause: Optional[str] = None
    impact_assessment: Optional[str] = None
    timestamp: datetime = None
    
    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = datetime.utcnow()
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for serialization"""
        return {
            "insight_type": self.insight_type,
            "title": self.title,
            "description": self.description,
            "confidence": self.confidence,
            "recommendations": self.recommendations,
            "root_cause": self.root_cause,
            "impact_assessment": self.impact_assessment,
            "timestamp": self.timestamp.isoformat()
        }


class LLMInsightService:
    """LLM service for generating explainable insights"""
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self.openai_client: Optional[openai.AsyncOpenAI] = None
        self.running = False
        self.insight_cache: Dict[str, Insight] = {}
        
    async def initialize(self):
        """Initialize LLM service"""
        try:
            if not self.settings.openai_api_key:
                logger.warning("OpenAI API key not provided, LLM service will use mock responses")
                return
            
            # Initialize OpenAI client
            self.openai_client = openai.AsyncOpenAI(
                api_key=self.settings.openai_api_key
            )
            
            # Test connection
            await self._test_connection()
            
            logger.info("LLM insight service initialized")
            
        except Exception as e:
            logger.error(f"Failed to initialize LLM service: {e}")
            raise
    
    async def _test_connection(self):
        """Test OpenAI API connection"""
        try:
            if self.openai_client:
                response = await self.openai_client.chat.completions.create(
                    model=self.settings.llm_model,
                    messages=[{"role": "user", "content": "Hello"}],
                    max_tokens=10
                )
                logger.info("OpenAI API connection successful")
        except Exception as e:
            logger.error(f"OpenAI API connection failed: {e}")
            raise
    
    async def start(self):
        """Start the LLM service"""
        self.running = True
        logger.info("Starting LLM insight service...")
        
        # Start background tasks
        tasks = [
            asyncio.create_task(self._cache_cleanup())
        ]
        
        await asyncio.gather(*tasks)
    
    async def _cache_cleanup(self):
        """Periodic cache cleanup"""
        while self.running:
            try:
                # Remove insights older than 1 hour
                cutoff_time = datetime.utcnow().timestamp() - 3600
                keys_to_remove = [
                    key for key, insight in self.insight_cache.items()
                    if insight.timestamp.timestamp() < cutoff_time
                ]
                
                for key in keys_to_remove:
                    del self.insight_cache[key]
                
                logger.debug(f"Cleaned up {len(keys_to_remove)} cached insights")
                await asyncio.sleep(300)  # Clean up every 5 minutes
                
            except Exception as e:
                logger.error(f"Error in cache cleanup: {e}")
                await asyncio.sleep(60)
    
    async def generate_anomaly_insight(self, anomaly_data: Dict[str, Any]) -> Insight:
        """Generate insight for detected anomaly"""
        try:
            # Check cache first
            cache_key = self._generate_cache_key(anomaly_data)
            if cache_key in self.insight_cache:
                return self.insight_cache[cache_key]
            
            # Generate insight using LLM
            insight = await self._analyze_anomaly_with_llm(anomaly_data)
            
            # Cache the insight
            self.insight_cache[cache_key] = insight
            
            return insight
            
        except Exception as e:
            logger.error(f"Failed to generate anomaly insight: {e}")
            return self._create_fallback_insight(anomaly_data)
    
    async def _analyze_anomaly_with_llm(self, anomaly_data: Dict[str, Any]) -> Insight:
        """Analyze anomaly using LLM"""
        try:
            if not self.openai_client:
                return self._create_fallback_insight(anomaly_data)
            
            # Prepare context for LLM
            context = self._prepare_anomaly_context(anomaly_data)
            
            # Create prompt
            prompt = f"""
            As an AI observability expert, analyze this anomaly detection result and provide insights:
            
            {context}
            
            Please provide:
            1. A clear title for the insight
            2. A detailed description of what the anomaly indicates
            3. Potential root causes
            4. Impact assessment
            5. Specific recommendations for resolution
            6. Confidence level (0-1)
            
            Format your response as JSON with the following structure:
            {{
                "title": "Insight title",
                "description": "Detailed description",
                "root_cause": "Potential root cause",
                "impact_assessment": "Impact on system",
                "recommendations": ["recommendation1", "recommendation2"],
                "confidence": 0.85
            }}
            """
            
            # Call OpenAI API
            response = await self.openai_client.chat.completions.create(
                model=self.settings.llm_model,
                messages=[
                    {"role": "system", "content": "You are an expert in system observability and anomaly detection."},
                    {"role": "user", "content": prompt}
                ],
                max_tokens=self.settings.llm_max_tokens,
                temperature=0.3
            )
            
            # Parse response
            content = response.choices[0].message.content
            insight_data = json.loads(content)
            
            return Insight(
                insight_type="anomaly_analysis",
                title=insight_data.get("title", "Anomaly Detected"),
                description=insight_data.get("description", "An anomaly was detected in the system"),
                confidence=insight_data.get("confidence", 0.5),
                recommendations=insight_data.get("recommendations", []),
                root_cause=insight_data.get("root_cause"),
                impact_assessment=insight_data.get("impact_assessment")
            )
            
        except Exception as e:
            logger.error(f"Error analyzing anomaly with LLM: {e}")
            return self._create_fallback_insight(anomaly_data)
    
    def _prepare_anomaly_context(self, anomaly_data: Dict[str, Any]) -> str:
        """Prepare context for LLM analysis"""
        context_parts = []
        
        # Add anomaly details
        if "anomaly_score" in anomaly_data:
            context_parts.append(f"Anomaly Score: {anomaly_data['anomaly_score']}")
        
        if "model_used" in anomaly_data:
            context_parts.append(f"Detection Model: {anomaly_data['model_used']}")
        
        if "explanation" in anomaly_data:
            context_parts.append(f"Model Explanation: {anomaly_data['explanation']}")
        
        # Add original event details
        if "original_event" in anomaly_data:
            original = anomaly_data["original_event"]
            if "data" in original:
                data = original["data"]
                context_parts.append(f"Service: {data.get('service', 'Unknown')}")
                context_parts.append(f"Log Level: {data.get('level', 'Unknown')}")
                context_parts.append(f"Message: {data.get('message', 'No message')}")
                
                # Add features if available
                if "features" in data:
                    features = data["features"]
                    context_parts.append(f"Features: {json.dumps(features, indent=2)}")
        
        return "\n".join(context_parts)
    
    def _create_fallback_insight(self, anomaly_data: Dict[str, Any]) -> Insight:
        """Create fallback insight when LLM is unavailable"""
        return Insight(
            insight_type="anomaly_analysis",
            title="Anomaly Detected",
            description="An anomaly was detected in the system logs. Manual investigation recommended.",
            confidence=0.5,
            recommendations=[
                "Review the log message for error patterns",
                "Check system metrics for related issues",
                "Verify service health and dependencies",
                "Consider scaling or restarting affected services"
            ],
            root_cause="Requires manual investigation",
            impact_assessment="Unknown - requires further analysis"
        )
    
    def _generate_cache_key(self, anomaly_data: Dict[str, Any]) -> str:
        """Generate cache key for anomaly data"""
        # Create a simple hash of the anomaly data
        key_data = {
            "anomaly_score": anomaly_data.get("anomaly_score", 0),
            "model_used": anomaly_data.get("model_used", ""),
            "service": anomaly_data.get("original_event", {}).get("data", {}).get("service", "")
        }
        return str(hash(json.dumps(key_data, sort_keys=True)))
    
    async def generate_trend_insight(self, trend_data: Dict[str, Any]) -> Insight:
        """Generate insight for trend analysis"""
        try:
            if not self.openai_client:
                return self._create_fallback_trend_insight(trend_data)
            
            # Prepare trend context
            context = self._prepare_trend_context(trend_data)
            
            # Create prompt
            prompt = f"""
            As an AI observability expert, analyze this system trend data and provide insights:
            
            {context}
            
            Please provide:
            1. A clear title for the trend insight
            2. A detailed description of the trend
            3. Potential implications
            4. Recommendations for action
            5. Confidence level (0-1)
            
            Format your response as JSON with the following structure:
            {{
                "title": "Trend insight title",
                "description": "Detailed trend description",
                "implications": "Potential implications",
                "recommendations": ["recommendation1", "recommendation2"],
                "confidence": 0.75
            }}
            """
            
            # Call OpenAI API
            response = await self.openai_client.chat.completions.create(
                model=self.settings.llm_model,
                messages=[
                    {"role": "system", "content": "You are an expert in system observability and trend analysis."},
                    {"role": "user", "content": prompt}
                ],
                max_tokens=self.settings.llm_max_tokens,
                temperature=0.3
            )
            
            # Parse response
            content = response.choices[0].message.content
            insight_data = json.loads(content)
            
            return Insight(
                insight_type="trend_analysis",
                title=insight_data.get("title", "Trend Analysis"),
                description=insight_data.get("description", "System trend analysis"),
                confidence=insight_data.get("confidence", 0.5),
                recommendations=insight_data.get("recommendations", []),
                impact_assessment=insight_data.get("implications")
            )
            
        except Exception as e:
            logger.error(f"Error generating trend insight: {e}")
            return self._create_fallback_trend_insight(trend_data)
    
    def _prepare_trend_context(self, trend_data: Dict[str, Any]) -> str:
        """Prepare context for trend analysis"""
        context_parts = []
        
        # Add trend metrics
        if "metrics" in trend_data:
            metrics = trend_data["metrics"]
            for metric, value in metrics.items():
                context_parts.append(f"{metric}: {value}")
        
        # Add time range
        if "time_range" in trend_data:
            context_parts.append(f"Time Range: {trend_data['time_range']}")
        
        # Add service information
        if "services" in trend_data:
            services = trend_data["services"]
            context_parts.append(f"Services: {', '.join(services)}")
        
        return "\n".join(context_parts)
    
    def _create_fallback_trend_insight(self, trend_data: Dict[str, Any]) -> Insight:
        """Create fallback trend insight"""
        return Insight(
            insight_type="trend_analysis",
            title="System Trend Analysis",
            description="System trend analysis completed. Review metrics for patterns.",
            confidence=0.5,
            recommendations=[
                "Monitor key performance indicators",
                "Set up alerts for threshold breaches",
                "Review capacity planning",
                "Analyze seasonal patterns"
            ],
            impact_assessment="Trend analysis provides baseline for system behavior"
        )
    
    async def generate_root_cause_analysis(self, incident_data: Dict[str, Any]) -> Insight:
        """Generate root cause analysis for incidents"""
        try:
            if not self.openai_client:
                return self._create_fallback_rca_insight(incident_data)
            
            # Prepare incident context
            context = self._prepare_incident_context(incident_data)
            
            # Create prompt
            prompt = f"""
            As an AI incident response expert, perform root cause analysis for this incident:
            
            {context}
            
            Please provide:
            1. A clear title for the root cause analysis
            2. Detailed description of the incident
            3. Identified root cause
            4. Contributing factors
            5. Prevention recommendations
            6. Confidence level (0-1)
            
            Format your response as JSON with the following structure:
            {{
                "title": "RCA title",
                "description": "Incident description",
                "root_cause": "Identified root cause",
                "contributing_factors": ["factor1", "factor2"],
                "recommendations": ["recommendation1", "recommendation2"],
                "confidence": 0.8
            }}
            """
            
            # Call OpenAI API
            response = await self.openai_client.chat.completions.create(
                model=self.settings.llm_model,
                messages=[
                    {"role": "system", "content": "You are an expert in incident response and root cause analysis."},
                    {"role": "user", "content": prompt}
                ],
                max_tokens=self.settings.llm_max_tokens,
                temperature=0.2
            )
            
            # Parse response
            content = response.choices[0].message.content
            insight_data = json.loads(content)
            
            return Insight(
                insight_type="root_cause_analysis",
                title=insight_data.get("title", "Root Cause Analysis"),
                description=insight_data.get("description", "Incident root cause analysis"),
                confidence=insight_data.get("confidence", 0.5),
                recommendations=insight_data.get("recommendations", []),
                root_cause=insight_data.get("root_cause")
            )
            
        except Exception as e:
            logger.error(f"Error generating root cause analysis: {e}")
            return self._create_fallback_rca_insight(incident_data)
    
    def _prepare_incident_context(self, incident_data: Dict[str, Any]) -> str:
        """Prepare context for incident analysis"""
        context_parts = []
        
        # Add incident details
        if "incident_id" in incident_data:
            context_parts.append(f"Incident ID: {incident_data['incident_id']}")
        
        if "severity" in incident_data:
            context_parts.append(f"Severity: {incident_data['severity']}")
        
        if "affected_services" in incident_data:
            services = incident_data["affected_services"]
            context_parts.append(f"Affected Services: {', '.join(services)}")
        
        if "error_messages" in incident_data:
            errors = incident_data["error_messages"]
            context_parts.append(f"Error Messages: {', '.join(errors)}")
        
        if "timeline" in incident_data:
            timeline = incident_data["timeline"]
            context_parts.append(f"Timeline: {json.dumps(timeline, indent=2)}")
        
        return "\n".join(context_parts)
    
    def _create_fallback_rca_insight(self, incident_data: Dict[str, Any]) -> Insight:
        """Create fallback root cause analysis"""
        return Insight(
            insight_type="root_cause_analysis",
            title="Root Cause Analysis",
            description="Incident root cause analysis requires manual investigation.",
            confidence=0.3,
            recommendations=[
                "Review incident timeline",
                "Analyze error logs and metrics",
                "Check system dependencies",
                "Interview affected teams",
                "Document findings and lessons learned"
            ],
            root_cause="Requires manual investigation"
        )
    
    async def shutdown(self):
        """Shutdown the LLM service"""
        logger.info("Shutting down LLM insight service...")
        self.running = False
        
        try:
            if self.openai_client:
                await self.openai_client.close()
            
            logger.info("LLM insight service shutdown complete")
            
        except Exception as e:
            logger.error(f"Error during LLM service shutdown: {e}")
