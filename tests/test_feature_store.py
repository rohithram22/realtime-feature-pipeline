"""Tests for the Redis layout, the Redis sink and the API, using fakeredis (an
in-memory imitation of Redis), so no real Redis is needed."""
import fakeredis
import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from common.feature_store import TTL_SECONDS, from_redis, key_for, to_redis
from common.schema import now_ms
from stage1_consumer.sinks import RedisSink

NOW = now_ms()
FEATURES = {
    "user_id": 206, "plays_5m": 12, "plays_1h": 140, "skips_1h": 30, "finishes_1h": 90,
    "skip_rate_1h": 0.25, "avg_rating_1h": None, "top_genre_1h": "pop",
    "top_genre_share_1h": 0.66, "as_of_event_time_ms": NOW - 2_000,
    "last_emit_time_ms": NOW - 2_000, "computed_at_ms": NOW - 1_950,
}


def test_redis_round_trip_preserves_values_and_none():
    assert from_redis(to_redis(FEATURES)) == FEATURES


def test_everything_stored_as_strings_with_none_as_empty():
    stored = to_redis(FEATURES)
    assert all(isinstance(v, str) for v in stored.values())
    assert stored["avg_rating_1h"] == ""


def test_sink_writes_hash_with_ttl():
    client = fakeredis.FakeRedis(decode_responses=True)
    sink = RedisSink(client)
    sink.write({206: FEATURES})
    key = key_for(206)
    assert from_redis(client.hgetall(key)) == FEATURES
    assert 0 < client.ttl(key) <= TTL_SECONDS


def test_sink_overwrites_old_values():
    client = fakeredis.FakeRedis(decode_responses=True)
    sink = RedisSink(client)
    sink.write({206: FEATURES})
    sink.write({206: {**FEATURES, "plays_1h": 141, "skip_rate_1h": None}})
    stored = from_redis(client.hgetall(key_for(206)))
    assert stored["plays_1h"] == 141
    assert stored["skip_rate_1h"] is None


@pytest.fixture
def api():
    server = fakeredis.FakeServer()
    writer = fakeredis.FakeRedis(server=server, decode_responses=True)
    reader = fakeredis.FakeAsyncRedis(server=server, decode_responses=True)
    RedisSink(writer).write({206: FEATURES})
    with TestClient(create_app(reader)) as client:
        yield client


def test_known_user_returns_features(api):
    body = api.get("/features/206").json()
    assert body["found"] is True
    assert body["features"]["plays_1h"] == 140
    assert body["features"]["avg_rating_1h"] is None
    assert body["age_ms"] >= 2_000  # at least the 2 seconds we set up


def test_unknown_user_gets_defaults_not_an_error(api):
    response = api.get("/features/999999")
    assert response.status_code == 200
    body = response.json()
    assert body["found"] is False
    assert body["features"]["plays_1h"] == 0
    assert body["features"]["skip_rate_1h"] is None


def test_invalid_user_id_is_rejected(api):
    assert api.get("/features/abc").status_code == 422
    assert api.get("/features/-1").status_code == 422


def test_batch_returns_results_in_request_order(api):
    body = api.get("/features", params={"user_ids": [999, 206]}).json()
    assert [r["user_id"] for r in body["results"]] == [999, 206]
    assert [r["found"] for r in body["results"]] == [False, True]


def test_batch_size_is_limited(api):
    assert api.get("/features", params={"user_ids": list(range(101))}).status_code == 422


def test_health(api):
    assert api.get("/health").json() == {"status": "ok"}