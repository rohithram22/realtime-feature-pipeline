"""Step 2 smoke test: can code in the dev container reach Kafka and Redis?

Run from the repo root:  python scripts/smoke_test.py
"""
import sys
import time
import uuid

import redis
from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = "127.0.0.1:9092"
TOPIC = "smoke-test"


def check_kafka() -> None:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    md = admin.list_topics(timeout=10)
    # Broker addresses printed here are the ADVERTISED listeners.
    brokers = [str(b) for b in md.brokers.values()]
    print(f"[kafka] connected  cluster_id={md.cluster_id}  advertised_brokers={brokers}")

    if TOPIC not in md.topics:
        futures = admin.create_topics([NewTopic(TOPIC, num_partitions=1, replication_factor=1)])
        futures[TOPIC].result()  # raises if creation failed
        print(f"[kafka] created topic '{TOPIC}'")

    token = str(uuid.uuid4())
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    producer.produce(TOPIC, key="smoke", value=token)
    if producer.flush(10) != 0:
        raise RuntimeError("message was not delivered within 10s")
    print(f"[kafka] produced   value={token}")

    # A brand-new group id + 'earliest' means: read the topic from the beginning.
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"smoke-{token}",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TOPIC])
    deadline = time.time() + 15
    try:
        while time.time() < deadline:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            if msg.value().decode() == token:
                print(f"[kafka] consumed   partition={msg.partition()} offset={msg.offset()}")
                return
    finally:
        consumer.close()
    raise RuntimeError("did not read our message back within 15s")


def check_redis() -> None:
    r = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True)
    t0 = time.perf_counter()
    r.ping()
    rtt_ms = (time.perf_counter() - t0) * 1000
    r.hset("smoke:user:0", mapping={"plays_5m": 3, "skip_rate_1h": 0.25})
    assert r.hgetall("smoke:user:0") == {"plays_5m": "3", "skip_rate_1h": "0.25"}
    r.delete("smoke:user:0")
    policy = r.config_get("maxmemory-policy")["maxmemory-policy"]
    print(f"[redis] connected  ping_rtt={rtt_ms:.2f}ms  eviction_policy={policy}")


if __name__ == "__main__":
    try:
        check_kafka()
        check_redis()
    except Exception as exc:  # noqa: BLE001 - a smoke test should report any failure
        print(f"SMOKE TEST FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
    print("ALL GOOD")