"""Fraud scoring API.

Run from the assignment directory, with ONE worker (the feature state lives in this process):
    uvicorn service.app:app --port 8000
"""

import logging
import os
import signal
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Protocol

import joblib
import pandas as pd
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from service.consumer import MAX_LAG_MESSAGES, FeatureConsumer
from service.features import FeatureStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger(__name__)


class Feed(Protocol):
    """What the app needs from the feature feed (FeatureConsumer, or a stub in tests)."""

    store: FeatureStore

    def start(self) -> None: ...
    def stop(self, timeout_s: float = ...) -> None: ...
    def alive(self) -> bool: ...
    def status(self) -> dict: ...


class Transaction(BaseModel):
    transaction_id: str
    merchant_id: str
    terminal_id: str
    timestamp: datetime  # event time; the features are computed as of this instant
    amount: float
    currency: str
    card_scheme: str
    mcc: str


class Score(BaseModel):
    transaction_id: str
    score: float
    model_version: str
    features: dict[str, float]


def _default_feed() -> FeatureConsumer:
    return FeatureConsumer(
        FeatureStore(),
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        topic=os.getenv("KAFKA_TOPIC", "transactions"),
        max_lag_messages=int(os.getenv("MAX_LAG_MESSAGES", MAX_LAG_MESSAGES)),
        # The feature state can no longer be kept up to date: shut down gracefully and let the
        # orchestrator restart us. The restart rebuilds the state from Kafka.
        on_fatal=lambda: os.kill(os.getpid(), signal.SIGTERM),
    )


def create_app(feed: Feed | None = None, model_path: str | None = None) -> FastAPI:
    """Build the app. Tests inject their own `feed`; the service uses a Kafka-backed one."""
    model_path = model_path or os.getenv("MODEL_PATH", "model.joblib")
    artifact: dict = {}

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        artifact.update(joblib.load(model_path))
        artifact["version"] = os.getenv("MODEL_VERSION", os.path.basename(model_path))
        app.state.feed = feed or _default_feed()
        app.state.feed.start()
        logger.info("Model %s loaded, feature consumer started", artifact["version"])
        yield
        logger.info("Shutting down: stopping feature consumer")
        app.state.feed.stop()

    app = FastAPI(title="fraud-scoring", lifespan=lifespan)

    def readiness() -> dict:
        status = app.state.feed.status()
        if not artifact:
            status = {**status, "ready": False, "reason": "model not loaded"}
        return status

    @app.post("/score")
    def score(txn: Transaction) -> Score:
        status = readiness()
        if not status["ready"]:
            # Features would be incomplete (e.g. empty after a restart): refuse, don't mis-score.
            raise HTTPException(503, detail=status["reason"], headers={"Retry-After": "5"})
        store = app.state.feed.store
        if not store.can_serve(txn.timestamp):
            # Part of its window has already been evicted: features would be too low.
            raise HTTPException(422, detail="timestamp too far behind the newest event")
        features = {
            "amount": txn.amount,
            **store.get(txn.merchant_id, txn.terminal_id, as_of=txn.timestamp),
        }
        row = pd.DataFrame([features])[artifact["features"]]
        probability = artifact["model"].predict_proba(row)[0, 1]
        return Score(
            transaction_id=txn.transaction_id,
            score=float(probability),
            model_version=artifact["version"],
            features=features,
        )

    @app.get("/health")
    @app.get("/health/live")
    def live() -> JSONResponse:
        """Liveness: fails only if the process cannot recover by itself (consumer dead)."""
        ok = app.state.feed.alive()
        return JSONResponse({"status": "ok" if ok else "dead"}, 200 if ok else 500)

    @app.get("/health/ready")
    def ready() -> JSONResponse:
        """Readiness: model loaded, feature state replayed, Kafka reachable, lag small."""
        status = readiness()
        return JSONResponse(status, 200 if status["ready"] else 503)

    return app


app = create_app()
