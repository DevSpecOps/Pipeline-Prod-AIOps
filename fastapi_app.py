import os
import time
import asyncio
import logging
import numpy as np
import pandas as pd
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, BackgroundTasks, Response
from pydantic import BaseModel
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import LabelEncoder, StandardScaler
from sklearn.pipeline import make_pipeline
from clickhouse_driver import Client as SyncClient
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST', 'clickhouse')

# Global state: tuple (clf, le_cat, model_version)
model_state = None
model_ready = False

# Prometheus metrics
REQUESTS = Counter('http_requests_total', 'Total HTTP requests', ['method', 'endpoint'])
REQUEST_DURATION = Histogram('http_request_duration_seconds', 'HTTP request duration', ['method', 'endpoint'])
PREDICTION_COUNTER = Counter('predictions_total', 'Total predictions made', ['category'])
PREDICTION_CONFIDENCE = Histogram(
    'prediction_confidence',
    'Maximum predicted class probability',
    buckets=[0.1, 0.2, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95, 0.99, 1.0]
)
CACHE_HITS = Counter('cache_hits_total', 'Cache hits', ['endpoint'])
PREDICTION_ERRORS = Counter('prediction_errors_total', 'Total failed model predictions', ['reason'])

# Simple in-memory cache
_cache = {}
CACHE_TTL = 60

def get_from_cache(key):
    if key in _cache:
        value, expiry = _cache[key]
        if time.time() < expiry:
            return value
        else:
            del _cache[key]
    return None

def set_to_cache(key, value, ttl=CACHE_TTL):
    _cache[key] = (value, time.time() + ttl)

def normalize_endpoint(path: str) -> str:
    if path.startswith("/predict/"):
        return "/predict/{user_id}"
    return path

def _train_sync():
    global model_state, model_ready
    try:
        client = SyncClient(host=CLICKHOUSE_HOST, user='default', password='')
        data = client.execute('SELECT amount, product_category FROM orders')

        if not data:
            logger.info("No data in ClickHouse, waiting for next cycle")
            return

        df = pd.DataFrame(data, columns=['amount', 'product_category'])

        new_le_cat = LabelEncoder()
        df['cat_enc'] = new_le_cat.fit_transform(df['product_category'])

        X = df[['amount']].values
        y_cat = df['cat_enc'].values

        new_clf = make_pipeline(
            StandardScaler(),
            LogisticRegression(max_iter=1000)
        )
        new_clf.fit(X, y_cat)

        # Atomic swap with version bump + cache invalidation
        next_version = model_state[2] + 1 if model_state is not None else 1
        model_state = (new_clf, new_le_cat, next_version)
        _cache.clear()
        model_ready = True
        logger.info(f"Models retrained on {len(data)} samples (version={next_version})")
    except Exception as e:
        logger.error(f"Training error: {e}")

async def train_models_async():
    await asyncio.to_thread(_train_sync)

async def periodic_training(interval=20):
    await asyncio.sleep(30)  # initial delay
    while True:
        try:
            await train_models_async()
        except Exception as e:
            logger.error(f"Periodic training error: {e}")
        await asyncio.sleep(interval)

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting API...")
    asyncio.create_task(periodic_training(interval=20))
    yield
    logger.info("Shutting down API...")

app = FastAPI(title="MLOps Pipeline API", lifespan=lifespan)

@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.time()
    response = await call_next(request)
    duration = time.time() - start
    endpoint = normalize_endpoint(request.url.path)
    REQUESTS.labels(method=request.method, endpoint=endpoint).inc()
    REQUEST_DURATION.labels(method=request.method, endpoint=endpoint).observe(duration)
    return response

async def get_prediction(user_id: int, amount: float):
    current_state = model_state
    if not model_ready or current_state is None:
        return None, False

    clf_local, le_cat_local, model_version = current_state
    cache_key = f"pred_{model_version}_{user_id}_{amount}"
    cached = get_from_cache(cache_key)
    if cached is not None:
        return cached, True

    try:
        X_pred = [[float(amount)]]
        probs = clf_local.predict_proba(X_pred)[0]
        pred_idx = int(np.argmax(probs))
        category = le_cat_local.inverse_transform([pred_idx])[0]
        confidence = float(probs[pred_idx])
        amount_pred = float(amount)

        result = (category, amount_pred, confidence)
        if model_state is not None and model_state[2] == model_version:
            set_to_cache(cache_key, result)
        return result, False
    except Exception as e:
        logger.error(f"Prediction error: {e}")
        PREDICTION_ERRORS.labels(reason=type(e).__name__).inc()
        return None, False

class PredictionResponse(BaseModel):
    user_id: int
    predicted_category: str
    predicted_amount: float
    confidence: float = 0.0
    from_cache: bool = False

@app.get("/predict/{user_id}", response_model=PredictionResponse)
async def predict(user_id: int, amount: float = 0.0):
    result, from_cache = await get_prediction(user_id, amount)
    if result is None:
        if not model_ready:
            return PredictionResponse(user_id=user_id, predicted_category="no_data", predicted_amount=0.0, confidence=0.0, from_cache=False)
        else:
            return PredictionResponse(user_id=user_id, predicted_category="error", predicted_amount=0.0, confidence=0.0, from_cache=False)

    category, amount_pred, confidence = result
    if from_cache:
        CACHE_HITS.labels(endpoint="/predict/{user_id}").inc()
    PREDICTION_COUNTER.labels(category=category).inc()
    PREDICTION_CONFIDENCE.observe(confidence)

    return PredictionResponse(
        user_id=user_id,
        predicted_category=category,
        predicted_amount=amount_pred,
        confidence=round(confidence, 4),
        from_cache=from_cache
    )

@app.get("/metrics")
async def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.get("/health")
async def health():
    try:
        client = SyncClient(host=CLICKHOUSE_HOST, user='default', password='')
        client.execute('SELECT 1')
        db_ok = True
    except Exception as e:
        logger.error(f"Health check DB error: {e}")
        db_ok = False
    return {
        "status": "ok" if db_ok and model_ready else "degraded",
        "db_connected": db_ok,
        "model_ready": model_ready,
        "cache_available": True
    }

@app.post("/retrain")
async def retrain(background_tasks: BackgroundTasks):
    background_tasks.add_task(train_models_async)
    return {"status": "training_started"}
