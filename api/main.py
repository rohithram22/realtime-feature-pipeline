"""Feature-serving API: the only door a model needs to the online feature store.

Run from the repo root:
    uvicorn api.main:app --port 8000
Then open http://localhost:8000/docs for interactive documentation.
"""
from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Optional

import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Path, Query, Request
from pydantic import BaseModel, Field

from common.config import REDIS_HOST, REDIS_PORT
from common.feature_store import FEATURE_VERSION, from_redis, key_for
from common.schema import now_ms

MAX_BATCH = 100

# What a model gets for a user we know nothing about (new, or idle > TTL).
# Counts are 0 (true: no activity seen); rates and genres are None (unknown).
DEFAULT_FEATURES = {
    "plays_5m": 0, "plays_1h": 0, "skips_1h": 0, "finishes_1h": 0,
    "skip_rate_1h": None, "avg_rating_1h": None,
    "top_genre_1h": None, "top_genre_share_1h": None,
}


class Features(BaseModel):
    plays_5m: int
    plays_1h: int
    skips_1h: int
    finishes_1h: int
    skip_rate_1h: Optional[float]
    avg_rating_1h: Optional[float]
    top_genre_1h: Optional[str]
    top_genre_share_1h: Optional[float]


class FeatureResponse(BaseModel):
    user_id: int
    found: bool = Field(description="False means defaults were returned (unknown or expired user)")
    feature_version: str
    features: Features
    as_of_event_time_ms: Optional[int] = Field(description="The features describe the hour before this moment")
    age_ms: Optional[int] = Field(description="How long ago that moment was")
    computed_at_ms: Optional[int]


class BatchResponse(BaseModel):
    results: list[FeatureResponse]


def build_response(user_id: int, raw: dict[str, str], now: int) -> FeatureResponse:
    if not raw:
        return FeatureResponse(
            user_id=user_id, found=False, feature_version=FEATURE_VERSION,
            features=Features(**DEFAULT_FEATURES),
            as_of_event_time_ms=None, age_ms=None, computed_at_ms=None,
        )
    f = from_redis(raw)
    return FeatureResponse(
        user_id=user_id, found=True, feature_version=FEATURE_VERSION,
        features=Features(**{name: f[name] for name in Features.model_fields}),
        as_of_event_time_ms=f["as_of_event_time_ms"],
        age_ms=now - f["as_of_event_time_ms"],
        computed_at_ms=f["computed_at_ms"],
    )


def create_app(client: aioredis.Redis | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # One connection pool for the whole process, created at startup and
        # shared by every request (opening a connection per request is slow).
        app.state.redis = client or aioredis.Redis(
            host=REDIS_HOST, port=REDIS_PORT, decode_responses=True,
        )
        yield
        await app.state.redis.aclose()

    app = FastAPI(title="Real-time feature API", version=FEATURE_VERSION, lifespan=lifespan)

    @app.get("/health")
    async def health(request: Request) -> dict:
        try:
            await request.app.state.redis.ping()
        except Exception as exc:  # noqa: BLE001 - report any failure as unhealthy
            raise HTTPException(status_code=503, detail=f"redis unavailable: {exc}")
        return {"status": "ok"}

    @app.get("/features/{user_id}", response_model=FeatureResponse)
    async def get_features(request: Request, user_id: int = Path(ge=0)) -> FeatureResponse:
        raw = await request.app.state.redis.hgetall(key_for(user_id))
        return build_response(user_id, raw, now_ms())

    @app.get("/features", response_model=BatchResponse)
    async def get_features_batch(
        request: Request,
        user_ids: list[int] = Query(min_length=1, max_length=MAX_BATCH),
    ) -> BatchResponse:
        # One round trip for the whole batch, like the consumer's writes.
        pipe = request.app.state.redis.pipeline(transaction=False)
        for user_id in user_ids:
            pipe.hgetall(key_for(user_id))
        raws = await pipe.execute()
        now = now_ms()
        return BatchResponse(results=[build_response(u, r, now) for u, r in zip(user_ids, raws)])

    return app


app = create_app()