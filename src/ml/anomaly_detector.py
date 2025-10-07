"""
ML-based Anomaly Detector
Implements Isolation Forest, LSTM, and Prophet models for anomaly detection
"""

import asyncio
import json
import pickle
import numpy as np
import pandas as pd
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional, Tuple
from dataclasses import dataclass
from pathlib import Path

from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler
from sklearn.model_selection import train_test_split
import tensorflow as tf
from tensorflow.keras.models import Sequential
from tensorflow.keras.layers import LSTM, Dense, Dropout
from tensorflow.keras.optimizers import Adam
from prophet import Prophet
from loguru import logger

from src.config.settings import Settings


@dataclass
class AnomalyResult:
    """Anomaly detection result"""
    is_anomaly: bool
    anomaly_score: float
    model_used: str
    confidence: float
    explanation: str
    timestamp: datetime
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for serialization"""
        return {
            "is_anomaly": self.is_anomaly,
            "anomaly_score": self.anomaly_score,
            "model_used": self.model_used,
            "confidence": self.confidence,
            "explanation": self.explanation,
            "timestamp": self.timestamp.isoformat()
        }


class AnomalyDetector:
    """ML-based anomaly detector using multiple models"""
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self.isolation_forest: Optional[IsolationForest] = None
        self.lstm_model: Optional[tf.keras.Model] = None
        self.prophet_model: Optional[Prophet] = None
        self.scaler: Optional[StandardScaler] = None
        self.running = False
        self.model_path = Path(settings.ml_model_path)
        self.model_path.mkdir(exist_ok=True)
        
        # Data buffers for training
        self.training_data: List[Dict[str, Any]] = []
        self.sequence_buffer: List[float] = []
        self.max_sequence_length = settings.lstm_sequence_length
        
    async def initialize(self):
        """Initialize ML models"""
        try:
            # Load or create models
            await self._load_or_create_models()
            
            # Initialize scaler
            self.scaler = StandardScaler()
            
            logger.info("ML anomaly detector initialized")
            
        except Exception as e:
            logger.error(f"Failed to initialize anomaly detector: {e}")
            raise
    
    async def _load_or_create_models(self):
        """Load existing models or create new ones"""
        try:
            # Load Isolation Forest
            isolation_forest_path = self.model_path / "isolation_forest.pkl"
            if isolation_forest_path.exists():
                with open(isolation_forest_path, 'rb') as f:
                    self.isolation_forest = pickle.load(f)
                logger.info("Loaded existing Isolation Forest model")
            else:
                self.isolation_forest = IsolationForest(
                    contamination=self.settings.isolation_forest_contamination,
                    random_state=42
                )
                logger.info("Created new Isolation Forest model")
            
            # Load LSTM model
            lstm_path = self.model_path / "lstm_model.h5"
            if lstm_path.exists():
                self.lstm_model = tf.keras.models.load_model(lstm_path)
                logger.info("Loaded existing LSTM model")
            else:
                await self._create_lstm_model()
                logger.info("Created new LSTM model")
            
            # Load Prophet model
            prophet_path = self.model_path / "prophet_model.pkl"
            if prophet_path.exists():
                with open(prophet_path, 'rb') as f:
                    self.prophet_model = pickle.load(f)
                logger.info("Loaded existing Prophet model")
            else:
                self.prophet_model = Prophet(
                    changepoint_prior_scale=self.settings.prophet_change_point_prior_scale
                )
                logger.info("Created new Prophet model")
                
        except Exception as e:
            logger.error(f"Error loading/creating models: {e}")
            raise
    
    async def _create_lstm_model(self):
        """Create LSTM model architecture"""
        try:
            self.lstm_model = Sequential([
                LSTM(50, return_sequences=True, input_shape=(self.max_sequence_length, 1)),
                Dropout(0.2),
                LSTM(50, return_sequences=False),
                Dropout(0.2),
                Dense(25),
                Dense(1)
            ])
            
            self.lstm_model.compile(
                optimizer=Adam(learning_rate=0.001),
                loss='mse',
                metrics=['mae']
            )
            
        except Exception as e:
            logger.error(f"Error creating LSTM model: {e}")
            raise
    
    async def start(self):
        """Start the anomaly detector"""
        self.running = True
        logger.info("Starting ML anomaly detector...")
        
        # Start background tasks
        tasks = [
            asyncio.create_task(self._training_loop()),
            asyncio.create_task(self._model_retraining())
        ]
        
        await asyncio.gather(*tasks)
    
    async def _training_loop(self):
        """Continuous training loop"""
        while self.running:
            try:
                # Collect training data
                await self._collect_training_data()
                
                # Retrain models periodically
                if len(self.training_data) >= 1000:  # Retrain when we have enough data
                    await self._retrain_models()
                
                await asyncio.sleep(60)  # Check every minute
                
            except Exception as e:
                logger.error(f"Error in training loop: {e}")
                await asyncio.sleep(10)
    
    async def _collect_training_data(self):
        """Collect training data from various sources"""
        try:
            # In a real implementation, this would collect data from Kafka, databases, etc.
            # For now, we'll simulate data collection
            sample_data = {
                "timestamp": datetime.utcnow(),
                "features": {
                    "message_length": np.random.randint(10, 500),
                    "word_count": np.random.randint(1, 100),
                    "has_error": np.random.choice([0, 1], p=[0.9, 0.1]),
                    "level_numeric": np.random.choice([0, 1, 2, 3, 4], p=[0.1, 0.6, 0.2, 0.08, 0.02]),
                    "hour": np.random.randint(0, 24),
                    "day_of_week": np.random.randint(0, 7)
                }
            }
            
            self.training_data.append(sample_data)
            
            # Keep only recent data
            if len(self.training_data) > 10000:
                self.training_data = self.training_data[-5000:]
                
        except Exception as e:
            logger.error(f"Error collecting training data: {e}")
    
    async def _retrain_models(self):
        """Retrain ML models with new data"""
        try:
            logger.info("Retraining ML models...")
            
            # Prepare training data
            df = pd.DataFrame(self.training_data)
            features = pd.json_normalize(df['features'])
            
            # Retrain Isolation Forest
            if len(features) > 100:
                self.isolation_forest.fit(features)
                await self._save_model(self.isolation_forest, "isolation_forest.pkl")
            
            # Retrain LSTM
            if len(features) > self.max_sequence_length:
                await self._retrain_lstm(features)
            
            # Retrain Prophet
            if len(features) > 100:
                await self._retrain_prophet(features)
            
            logger.info("Model retraining completed")
            
        except Exception as e:
            logger.error(f"Error retraining models: {e}")
    
    async def _retrain_lstm(self, features: pd.DataFrame):
        """Retrain LSTM model"""
        try:
            # Prepare sequence data
            sequence_data = self._prepare_sequence_data(features)
            
            if len(sequence_data) < self.max_sequence_length:
                return
            
            # Split data
            X, y = sequence_data[:-1], sequence_data[1:]
            X = X.reshape((X.shape[0], X.shape[1], 1))
            
            # Train model
            self.lstm_model.fit(
                X, y,
                epochs=10,
                batch_size=32,
                verbose=0
            )
            
            # Save model
            self.lstm_model.save(self.model_path / "lstm_model.h5")
            
        except Exception as e:
            logger.error(f"Error retraining LSTM: {e}")
    
    def _prepare_sequence_data(self, features: pd.DataFrame) -> np.ndarray:
        """Prepare sequence data for LSTM"""
        try:
            # Use a simple feature (message_length) for sequence prediction
            sequence = features['message_length'].values
            
            # Create sequences
            sequences = []
            for i in range(len(sequence) - self.max_sequence_length + 1):
                sequences.append(sequence[i:i + self.max_sequence_length])
            
            return np.array(sequences)
            
        except Exception as e:
            logger.error(f"Error preparing sequence data: {e}")
            return np.array([])
    
    async def _retrain_prophet(self, features: pd.DataFrame):
        """Retrain Prophet model"""
        try:
            # Prepare time series data
            df_prophet = pd.DataFrame({
                'ds': pd.date_range(start='2023-01-01', periods=len(features), freq='H'),
                'y': features['message_length'].values
            })
            
            # Fit Prophet model
            self.prophet_model.fit(df_prophet)
            
            # Save model
            await self._save_model(self.prophet_model, "prophet_model.pkl")
            
        except Exception as e:
            logger.error(f"Error retraining Prophet: {e}")
    
    async def _save_model(self, model, filename: str):
        """Save model to disk"""
        try:
            model_path = self.model_path / filename
            with open(model_path, 'wb') as f:
                pickle.dump(model, f)
                
        except Exception as e:
            logger.error(f"Error saving model {filename}: {e}")
    
    async def _model_retraining(self):
        """Periodic model retraining"""
        while self.running:
            try:
                # Retrain models every hour
                await asyncio.sleep(3600)
                
                if len(self.training_data) >= 100:
                    await self._retrain_models()
                
            except Exception as e:
                logger.error(f"Error in model retraining: {e}")
                await asyncio.sleep(60)
    
    async def detect_anomaly(self, features: Dict[str, Any]) -> AnomalyResult:
        """Detect anomaly using ensemble of models"""
        try:
            # Convert features to array
            feature_array = np.array(list(features.values())).reshape(1, -1)
            
            # Scale features
            if self.scaler:
                feature_array = self.scaler.fit_transform(feature_array)
            
            # Get predictions from all models
            isolation_result = await self._isolation_forest_predict(feature_array)
            lstm_result = await self._lstm_predict(feature_array)
            prophet_result = await self._prophet_predict(feature_array)
            
            # Ensemble decision
            anomaly_scores = [isolation_result['score'], lstm_result['score'], prophet_result['score']]
            is_anomaly = any(score > 0.5 for score in anomaly_scores)
            avg_score = np.mean(anomaly_scores)
            
            # Generate explanation
            explanation = self._generate_explanation(features, anomaly_scores)
            
            return AnomalyResult(
                is_anomaly=is_anomaly,
                anomaly_score=avg_score,
                model_used="ensemble",
                confidence=avg_score,
                explanation=explanation,
                timestamp=datetime.utcnow()
            )
            
        except Exception as e:
            logger.error(f"Error detecting anomaly: {e}")
            return AnomalyResult(
                is_anomaly=False,
                anomaly_score=0.0,
                model_used="error",
                confidence=0.0,
                explanation=f"Error in detection: {e}",
                timestamp=datetime.utcnow()
            )
    
    async def _isolation_forest_predict(self, features: np.ndarray) -> Dict[str, Any]:
        """Get Isolation Forest prediction"""
        try:
            if self.isolation_forest:
                score = self.isolation_forest.decision_function(features)[0]
                is_anomaly = self.isolation_forest.predict(features)[0] == -1
                return {"score": abs(score), "is_anomaly": is_anomaly}
            return {"score": 0.0, "is_anomaly": False}
        except Exception as e:
            logger.error(f"Error in Isolation Forest prediction: {e}")
            return {"score": 0.0, "is_anomaly": False}
    
    async def _lstm_predict(self, features: np.ndarray) -> Dict[str, Any]:
        """Get LSTM prediction"""
        try:
            if self.lstm_model:
                # For LSTM, we need sequence data
                # This is a simplified version
                prediction = self.lstm_model.predict(features, verbose=0)[0][0]
                score = abs(prediction - 0.5) * 2  # Convert to 0-1 scale
                return {"score": score, "is_anomaly": score > 0.5}
            return {"score": 0.0, "is_anomaly": False}
        except Exception as e:
            logger.error(f"Error in LSTM prediction: {e}")
            return {"score": 0.0, "is_anomaly": False}
    
    async def _prophet_predict(self, features: np.ndarray) -> Dict[str, Any]:
        """Get Prophet prediction"""
        try:
            if self.prophet_model:
                # Prophet needs time series data
                # This is a simplified version
                future = self.prophet_model.make_future_dataframe(periods=1)
                forecast = self.prophet_model.predict(future)
                
                # Calculate anomaly score based on forecast
                score = abs(forecast['yhat'].iloc[-1] - features[0][0]) / 100
                return {"score": min(score, 1.0), "is_anomaly": score > 0.5}
            return {"score": 0.0, "is_anomaly": False}
        except Exception as e:
            logger.error(f"Error in Prophet prediction: {e}")
            return {"score": 0.0, "is_anomaly": False}
    
    def _generate_explanation(self, features: Dict[str, Any], scores: List[float]) -> str:
        """Generate human-readable explanation for anomaly"""
        try:
            explanations = []
            
            # Check for specific patterns
            if features.get('has_error', False):
                explanations.append("Contains error keywords")
            
            if features.get('level_numeric', 1) >= 3:
                explanations.append("High severity level")
            
            if features.get('message_length', 0) > 500:
                explanations.append("Unusually long message")
            
            if features.get('hour', 12) < 6 or features.get('hour', 12) > 22:
                explanations.append("Unusual timing")
            
            # Add model-specific explanations
            if scores[0] > 0.5:
                explanations.append("Isolation Forest detected outlier")
            
            if scores[1] > 0.5:
                explanations.append("LSTM detected pattern deviation")
            
            if scores[2] > 0.5:
                explanations.append("Prophet detected trend anomaly")
            
            if not explanations:
                explanations.append("Multiple models detected anomaly")
            
            return "; ".join(explanations)
            
        except Exception as e:
            logger.error(f"Error generating explanation: {e}")
            return "Anomaly detected by ML models"
    
    async def shutdown(self):
        """Shutdown the anomaly detector"""
        logger.info("Shutting down ML anomaly detector...")
        self.running = False
        
        try:
            # Save final models
            if self.isolation_forest:
                await self._save_model(self.isolation_forest, "isolation_forest.pkl")
            
            if self.prophet_model:
                await self._save_model(self.prophet_model, "prophet_model.pkl")
            
            if self.lstm_model:
                self.lstm_model.save(self.model_path / "lstm_model.h5")
            
            logger.info("ML anomaly detector shutdown complete")
            
        except Exception as e:
            logger.error(f"Error during detector shutdown: {e}")
