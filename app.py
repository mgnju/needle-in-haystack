"""Scoring API: POST a transaction to /score and get back a fraud score."""

import json
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path

import pandas as pd
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, ConfigDict, Field, create_model
from xgboost import XGBClassifier


REQUESTS = Counter("needle_requests", "Requests to /score", ["status"])
LATENCY = Histogram(
    "needle_request_seconds",
    "Time taken to answer /score",
    buckets=(0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1),
)
PREDICTIONS = Counter("needle_predictions", "Transactions scored", ["result"])
SCORES = Histogram(
    "needle_fraud_score",
    "Fraud scores given by the model",
    buckets=(0.01, 0.1, 0.25, 0.5, 0.705, 0.9, 1.0),
)
# Start both at zero, so graphs don't begin with gaps.
PREDICTIONS.labels("fraud")
PREDICTIONS.labels("legitimate")


class _Strict(BaseModel):
    # Reject unknown fields, and NaN or infinity.
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


# One required number for each of V1..V28, plus a non-negative Amount.
Transaction = create_model(
    "Transaction",
    __base__=_Strict,
    **{f"V{i}": (float, ...) for i in range(1, 29)},
    Amount=(float, Field(..., ge=0)),
)


class Score(BaseModel):
    score: float
    is_fraud: bool


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Load the model once at startup, not on every request."""
    model_dir = Path(os.environ.get("MODEL_DIR", "model"))
    metadata = json.loads((model_dir / "metadata.json").read_text())
    model = XGBClassifier()
    model.load_model(model_dir / "model.json")
    app.state.model = model
    app.state.threshold = metadata["threshold"]
    app.state.features = metadata["features"]
    yield


app = FastAPI(title="needle-in-haystack", lifespan=lifespan)


@app.middleware("http")
async def measure(request: Request, call_next):
    """Count and time scoring requests, including rejected ones."""
    if request.url.path != "/score":
        return await call_next(request)
    start = time.perf_counter()
    status = 500  # what the client gets if the request raises
    try:
        response = await call_next(request)
        status = response.status_code
        return response
    finally:
        REQUESTS.labels(str(status)).inc()
        LATENCY.observe(time.perf_counter() - start)


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.exception_handler(RequestValidationError)
async def validation_error(request: Request, exc: RequestValidationError):
    # Leave the rejected value out of the reply: NaN and infinity can't be written as JSON.
    errors = [{"loc": e["loc"], "msg": e["msg"]} for e in exc.errors()]
    return JSONResponse(status_code=422, content={"detail": errors})


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/score", response_model=Score)
def score(transaction: Transaction, request: Request):
    state = request.app.state
    # Put the columns in the order the model was trained with.
    row = pd.DataFrame([transaction.model_dump()])[state.features]
    probability = float(state.model.predict_proba(row)[0, 1])
    is_fraud = probability >= state.threshold
    SCORES.observe(probability)
    PREDICTIONS.labels("fraud" if is_fraud else "legitimate").inc()
    return Score(score=probability, is_fraud=is_fraud)
