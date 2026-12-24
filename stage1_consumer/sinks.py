"""Where computed features go.

The consumer doesn't care where features end up; it hands each batch of updated
users to a "sink". MemorySink keeps them in a dict (handy for looking at them);
RedisSink writes them to the online feature store.
"""
from __future__ import annotations

from typing import Protocol

import redis
from redis.backoff import ExponentialBackoff
from redis.retry import Retry

from common.config import REDIS_HOST, REDIS_PORT
from common.feature_store import TTL_SECONDS, key_for, to_redis


class FeatureSink(Protocol):
    def write(self, features_by_user: dict[int, dict]) -> None:
        """Store the latest features for each user in the batch."""

    def close(self) -> None:
        """Flush and release resources."""


class MemorySink:
    """Keeps the most recent features per user in memory."""

    def __init__(self) -> None:
        self.latest: dict[int, dict] = {}
        self.writes = 0

    def write(self, features_by_user: dict[int, dict]) -> None:
        self.latest.update(features_by_user)
        self.writes += len(features_by_user)

    def close(self) -> None:
        pass


class RedisSink:
    """Writes each user's features as one Redis hash, a whole batch per round trip."""

    def __init__(self, client: redis.Redis | None = None) -> None:
        self.client = client or redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            # A brief network blip shouldn't crash the consumer: retry a few times,
            # waiting a little longer each time (50 ms, 100 ms, ... up to 1 s).
            retry=Retry(ExponentialBackoff(cap=1.0, base=0.05), retries=5),
            retry_on_error=[redis.ConnectionError, redis.TimeoutError],
        )
        self.client.ping()  # fail fast at startup if Redis isn't reachable
        self.writes = 0

    def write(self, features_by_user: dict[int, dict]) -> None:
        # A pipeline queues commands locally and sends them all in one network
        # round trip. transaction=False: we don't need MULTI/EXEC, because each
        # HSET is already atomic on its own (a reader never sees half a user).
        pipe = self.client.pipeline(transaction=False)
        for user_id, features in features_by_user.items():
            key = key_for(user_id)
            pipe.hset(key, mapping=to_redis(features))
            pipe.expire(key, TTL_SECONDS)  # idle users clean themselves up
        pipe.execute()
        self.writes += len(features_by_user)

    def close(self) -> None:
        self.client.close()