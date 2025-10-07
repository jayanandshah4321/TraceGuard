"""
Sample Log Generator
Generates sample logs for testing TraceGuard system
"""

import asyncio
import json
import random
import time
from datetime import datetime
from typing import Dict, Any

import aiohttp
from loguru import logger


class SampleLogGenerator:
    """Generate sample logs for testing"""
    
    def __init__(self, api_url: str = "http://localhost:8000"):
        self.api_url = api_url
        self.services = [
            "user-service", "auth-service", "payment-service", 
            "notification-service", "analytics-service"
        ]
        self.log_levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
        self.error_messages = [
            "Database connection failed",
            "Authentication timeout",
            "Payment processing error",
            "Memory limit exceeded",
            "Network timeout",
            "Invalid request format",
            "Service unavailable",
            "Rate limit exceeded"
        ]
        self.normal_messages = [
            "User login successful",
            "Payment processed",
            "Email sent",
            "Data synchronized",
            "Cache updated",
            "Request processed",
            "Health check passed",
            "Metrics collected"
        ]
    
    async def generate_log(self) -> Dict[str, Any]:
        """Generate a single log entry"""
        service = random.choice(self.services)
        level = random.choices(
            self.log_levels, 
            weights=[10, 60, 20, 8, 2]  # More INFO, fewer errors
        )[0]
        
        # Generate message based on level
        if level in ["ERROR", "CRITICAL"]:
            message = random.choice(self.error_messages)
        else:
            message = random.choice(self.normal_messages)
        
        # Add some randomness to create anomalies
        if random.random() < 0.1:  # 10% chance of anomaly
            message = f"UNUSUAL: {message} - {random.randint(1000, 9999)}"
        
        return {
            "timestamp": datetime.utcnow().isoformat(),
            "level": level,
            "message": message,
            "service": service,
            "trace_id": f"trace_{random.randint(100000, 999999)}",
            "span_id": f"span_{random.randint(10000, 99999)}",
            "attributes": {
                "user_id": random.randint(1, 1000),
                "request_id": f"req_{random.randint(100000, 999999)}",
                "duration_ms": random.randint(10, 5000)
            }
        }
    
    async def send_log(self, log_data: Dict[str, Any]) -> bool:
        """Send log to TraceGuard API"""
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    f"{self.api_url}/analyze",
                    json=log_data,
                    headers={"Content-Type": "application/json"}
                ) as response:
                    if response.status == 200:
                        result = await response.json()
                        if result.get("anomaly_detected"):
                            logger.warning(f"🚨 Anomaly detected: {result.get('explanation')}")
                        return True
                    else:
                        logger.error(f"Failed to send log: {response.status}")
                        return False
        except Exception as e:
            logger.error(f"Error sending log: {e}")
            return False
    
    async def run(self, duration: int = 300, interval: float = 1.0):
        """Run log generator for specified duration"""
        logger.info(f"Starting log generator for {duration} seconds...")
        
        start_time = time.time()
        log_count = 0
        
        while time.time() - start_time < duration:
            try:
                # Generate and send log
                log_data = await self.generate_log()
                success = await self.send_log(log_data)
                
                if success:
                    log_count += 1
                    logger.info(f"📝 Sent log #{log_count}: {log_data['service']} - {log_data['level']}")
                
                # Wait before next log
                await asyncio.sleep(interval)
                
            except KeyboardInterrupt:
                logger.info("Log generation stopped by user")
                break
            except Exception as e:
                logger.error(f"Error in log generation: {e}")
                await asyncio.sleep(5)
        
        logger.info(f"Log generation completed. Sent {log_count} logs.")


async def main():
    """Main function"""
    generator = SampleLogGenerator()
    
    # Run for 5 minutes, sending a log every 2 seconds
    await generator.run(duration=300, interval=2.0)


if __name__ == "__main__":
    asyncio.run(main())
