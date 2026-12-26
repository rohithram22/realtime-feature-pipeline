"""Check that Flink computes exactly the same features as Stage 1, without Kafka.

Feeds 5,000 simulated events (including late and broken ones) through the real
Stage 2 pipeline on a local Flink, then compares every user's features in Redis
with Stage 1's FeatureState fed the same events. Uses Redis database 1, so your
real features (database 0) are untouched.

Run from the repo root:  python -m stage2_flink.selftest
"""
import os

os.environ["REDIS_DB"] = "1"  # must be set before our modules read the config

import random  # noqa: E402
import sys  # noqa: E402
import time  # noqa: E402

import redis  # noqa: E402
from pyflink.common import Configuration, Types  # noqa: E402
from pyflink.datastream import StreamExecutionEnvironment  # noqa: E402

from common.config import REDIS_HOST, REDIS_PORT  # noqa: E402
from common.feature_store import from_redis, key_for  # noqa: E402
from common.schema import decode, encode, now_ms  # noqa: E402
from generator.produce import make_bad_payload  # noqa: E402
from generator.simulation import SimConfig, Simulation  # noqa: E402
from stage1_consumer.features import FeatureState  # noqa: E402
from stage2_flink.job import build, parse_args  # noqa: E402

COMPARE = ("plays_5m", "plays_1h", "skips_1h", "finishes_1h", "skip_rate_1h",
           "avg_rating_1h", "top_genre_1h", "top_genre_share_1h", "as_of_event_time_ms")


def main() -> None:
    client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=1, decode_responses=True)
    client.flushdb()

    sim = Simulation(SimConfig(n_users=200, late_fraction=0.05))
    rng = random.Random(1)
    start = now_ms() - 600_000
    values, good = [], []
    for i in range(5_000):
        payload = encode(sim.next_event(start + i * 100))
        if rng.random() < 0.01:
            payload = make_bad_payload(payload, rng)
        else:
            good.append(payload)
        values.append(payload.decode(errors="replace"))

    reference = FeatureState()  # Stage 1's logic, fed directly
    for payload in good:
        reference.apply(decode(payload).model_dump())

    config = Configuration()
    config.set_string("python.executable", sys.executable)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)  # a collection source has one reader; keep its order intact
    # --no-idle-refresh: at the end of a finite input Flink advances event time to
    # "infinity", which would fire every refresh timer and expire every user. Stage 1 has
    # no timers, so we turn them off to compare like with like.
    build(env, env.from_collection(values, type_info=Types.STRING()), parse_args(["--no-idle-refresh"]))
    started = time.monotonic()
    env.execute("stage2-selftest")

    mismatches = 0
    for user in reference.users:
        got, want = from_redis(client.hgetall(key_for(user))), reference.features(user, 0)
        for field in COMPARE:
            if got[field] != want[field]:
                mismatches += 1
                print(f"   user {user} {field}: flink={got[field]} stage1={want[field]}")
    print(f"ran {len(values)} events ({len(values) - len(good)} invalid) through Flink in "
          f"{time.monotonic() - started:.1f}s: {len(reference.users)} users compared, "
          f"{mismatches} mismatches")
    client.flushdb()
    sys.exit(1 if mismatches else 0)


if __name__ == "__main__":
    main()