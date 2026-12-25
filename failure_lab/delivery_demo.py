"""Delivery-guarantee lab: count a known number of events while crashing on purpose.

The job is trivial on purpose: count every message in the `lab-events` topic and
keep the total in Redis. We know the right answer (we produced it), so any
duplicate or loss shows up as a wrong total.

Three ways to do it, each crashing at random points (like `kill -9`):

  at-most-once   commit the Kafka offset BEFORE updating Redis.
                 A crash in between loses that batch:   total too LOW.
  at-least-once  update Redis, THEN commit the offset.
                 A crash in between counts it twice:    total too HIGH.
  exactly-once   store the count AND the last offset in Redis in ONE atomic
                 transaction, and resume from Redis's offset (not Kafka's).
                 A crash can't separate them:           total EXACT.

Run from the repo root:
    python -m failure_lab.delivery_demo setup              # create topic, produce N events
    python -m failure_lab.delivery_demo run at-least-once  # crash-and-restart until done
    python -m failure_lab.delivery_demo run at-most-once
    python -m failure_lab.delivery_demo run exactly-once
"""
from __future__ import annotations

import argparse
import os
import random
import subprocess
import sys
import time

import redis
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from common.config import KAFKA_BOOTSTRAP, PARTITIONER, REDIS_HOST, REDIS_PORT

TOPIC = "lab-events"
PARTITIONS = 3
MODES = ("at-most-once", "at-least-once", "exactly-once")
BATCH = 200


def r() -> redis.Redis:
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


def count_key(mode: str) -> str:
    return f"lab:{mode}:count"


def offset_key(mode: str, partition: int) -> str:
    return f"lab:{mode}:offset:{partition}"


# ---------------------------------------------------------------- setup
def setup(n: int) -> None:
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    if TOPIC in admin.list_topics(timeout=10).topics:
        admin.delete_topics([TOPIC])[TOPIC].result()
        time.sleep(2)
    admin.create_topics([NewTopic(TOPIC, num_partitions=PARTITIONS, replication_factor=1)])[TOPIC].result()
    time.sleep(1)

    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "partitioner": PARTITIONER,
                         "enable.idempotence": True, "linger.ms": 5})
    for i in range(n):
        producer.produce(TOPIC, key=str(i % 1000), value=str(i))
        if i % 10_000 == 0:
            producer.poll(0)
    remaining = producer.flush(30)
    assert remaining == 0, "some lab events were not delivered"


    # Forget the lab groups' old bookmarks so every mode starts from the beginning.
    groups = [f"lab-{mode}" for mode in MODES]
    for future in admin.delete_consumer_groups(groups).values():
        try:
            future.result()
        except Exception:  # noqa: BLE001 - the group may simply not exist yet
            pass
    client = r()
    for key in client.scan_iter("lab:*"):
        client.delete(key)
    print(f"created '{TOPIC}' with {n} events across {PARTITIONS} partitions; lab counters reset")


# ---------------------------------------------------------------- the three workers
def apply_exactly_once(client: redis.Redis, mode: str, partition: int, last_offset: int, n: int) -> bool:
    """Add n to the count and record last_offset, atomically, unless already applied.
    Returns False if this batch was already counted (a duplicate after a crash)."""
    with client.pipeline(transaction=True) as pipe:  # MULTI ... EXEC
        while True:
            try:
                pipe.watch(offset_key(mode, partition))  # abort if someone else changes it
                stored = pipe.get(offset_key(mode, partition))
                if stored is not None and int(stored) >= last_offset:
                    pipe.unwatch()
                    return False
                pipe.multi()
                pipe.incrby(count_key(mode), n)
                pipe.set(offset_key(mode, partition), last_offset)
                pipe.execute()
                return True
            except redis.WatchError:
                continue


def worker(mode: str, crash_prob: float, seed: int) -> None:
    """Consume until caught up. Exits with code 1 when it 'crashes', 0 when finished."""
    rng = random.Random(seed)
    client = r()
    group = f"lab-{mode}"
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,   # every commit in this lab is explicit
        # Static membership: a restarted worker with the same instance id takes over
        # its old place in the group at once, instead of the group waiting for the
        # crashed member's session to time out before handing out partitions.
        "group.instance.id": f"{group}-worker",
        "session.timeout.ms": 10_000,
    })

    def on_assign(c: Consumer, partitions: list[TopicPartition]) -> None:
        if mode != "exactly-once":
            return  # resume from Kafka's committed offsets, as usual
        # Exactly-once resumes from the offsets stored WITH the results in Redis.
        plan = []
        for p in partitions:
            stored = client.get(offset_key(mode, p.partition))
            plan.append(TopicPartition(TOPIC, p.partition, int(stored) + 1 if stored else 0))
        c.assign(plan)

    consumer.subscribe([TOPIC], on_assign=on_assign)
    ends = {p: consumer.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)[1]
            for p in range(PARTITIONS)}

    def crash_now() -> bool:
        return rng.random() < crash_prob

    while True:
        msgs = [m for m in consumer.consume(num_messages=BATCH, timeout=1.0) if not m.error()]
        if not msgs:
            # Use the COMMITTED offsets, not position(): a partition that was already
            # finished before this restart sends no messages, so its position stays unset.
            committed = consumer.committed([TopicPartition(TOPIC, p) for p in range(PARTITIONS)], timeout=10)
            caught_up = all(tp.offset >= ends[tp.partition] for tp in committed)
            if mode == "exactly-once":
                caught_up = all(
                    int(client.get(offset_key(mode, p)) or -1) + 1 >= ends[p] for p in range(PARTITIONS)
                )
            if caught_up:
                consumer.close()
                sys.exit(0)
            continue

        by_partition: dict[int, list] = {}
        for m in msgs:
            by_partition.setdefault(m.partition(), []).append(m)
        commit = [TopicPartition(TOPIC, p, ms[-1].offset() + 1) for p, ms in by_partition.items()]

        if mode == "at-most-once":
            consumer.commit(offsets=commit, asynchronous=False)   # 1. mark as done
            if crash_now():
                os._exit(1)                                       # crash: the batch is lost
            client.incrby(count_key(mode), len(msgs))             # 2. do the work

        elif mode == "at-least-once":
            client.incrby(count_key(mode), len(msgs))             # 1. do the work
            if crash_now():
                os._exit(1)                                       # crash: counted, not committed
            consumer.commit(offsets=commit, asynchronous=False)   # 2. mark as done

        else:  # exactly-once
            for p, ms in by_partition.items():
                apply_exactly_once(client, mode, p, ms[-1].offset(), len(ms))
                if crash_now():
                    os._exit(1)                                   # crash anywhere: still exact


# ---------------------------------------------------------------- orchestration
def run(mode: str, crash_prob: float) -> None:
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    md = admin.list_topics(TOPIC, timeout=10).topics[TOPIC]
    probe = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": "lab-probe"})
    expected = sum(probe.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)[1]
                   for p in md.partitions)
    probe.close()

    crashes, attempt = 0, 0
    started = time.monotonic()
    print(f"[{mode}] counting {expected} events, crashing with probability {crash_prob} per batch")
    while True:
        attempt += 1
        code = subprocess.call([sys.executable, "-m", "failure_lab.delivery_demo", "worker", mode,
                                "--crash-prob", str(crash_prob), "--seed", str(attempt)])
        if code == 0:
            break
        crashes += 1
        print(f"   crash #{crashes} - restarting", flush=True)

    counted = int(r().get(count_key(mode)) or 0)
    diff = counted - expected
    verdict = "EXACT" if diff == 0 else ("DUPLICATES" if diff > 0 else "LOST EVENTS")
    print(f"\n[{mode}] expected={expected}  counted={counted}  difference={diff:+d}  "
          f"crashes={crashes}  time={time.monotonic() - started:.0f}s  ->  {verdict}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("setup")
    s.add_argument("--events", type=int, default=100_000)
    for name in ("run", "worker"):
        w = sub.add_parser(name)
        w.add_argument("mode", choices=MODES)
        w.add_argument("--crash-prob", type=float, default=0.02)
        w.add_argument("--seed", type=int, default=0)
    args = p.parse_args()

    if args.cmd == "setup":
        setup(args.events)
    elif args.cmd == "run":
        run(args.mode, args.crash_prob)
    else:
        worker(args.mode, args.crash_prob, args.seed)


if __name__ == "__main__":
    main()