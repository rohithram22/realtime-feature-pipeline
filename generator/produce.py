"""Stream simulated user events into Kafka at a steady, configurable rate.

Examples (run from the repo root):
    python -m generator.produce --rate 200 --duration 30
    python -m generator.produce --rate 2000                 # until Ctrl-C
    python -m generator.produce --dry-run --count 5         # print events, no Kafka
    python -m generator.produce --rate 500 --late-fraction 0.05 --bad-fraction 0.01
"""
from __future__ import annotations

import argparse
import random
import signal
import sys
import time
from collections import Counter

import orjson
from confluent_kafka import KafkaException, Producer

from common.config import EVENTS_TOPIC, KAFKA_BOOTSTRAP, PARTITIONER
from common.schema import encode, key_for, now_ms
from generator.simulation import SimConfig, Simulation

# Every setting below is explained in the Step 4 walkthrough.
PRODUCER_CONFIG = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "partitioner": PARTITIONER,       # murmur2: same key -> same partition as Java/Flink
    "acks": "all",                    # wait until every in-sync replica has the event
    "enable.idempotence": True,       # retries can't create duplicates or reorder events
    "linger.ms": 5,                   # wait up to 5 ms to fill a batch before sending
    "compression.type": "lz4",        # compress each batch: cheap CPU, fewer bytes
    "client.id": "event-generator",
}


class Stats:
    """Counts what happened during the current reporting interval."""

    def __init__(self) -> None:
        self.sent = self.acked = self.failed = 0
        self.total_sent = self.total_acked = self.total_failed = 0
        self.ack_latencies_ms: list[float] = []
        self.per_partition: Counter[int] = Counter()

    def on_delivery(self, err, msg) -> None:
        """Called by the producer (inside poll/flush) once Kafka has answered."""
        if err is not None:
            self.failed += 1
            self.total_failed += 1
            print(f"delivery failed: {err}", file=sys.stderr)
            return
        self.acked += 1
        self.total_acked += 1
        self.per_partition[msg.partition()] += 1
        latency = msg.latency()  # seconds from produce() to the broker's acknowledgement
        if latency is not None:
            self.ack_latencies_ms.append(latency * 1000)

    def report(self, elapsed_s: float, interval_s: float, queue_len: int, behind_s: float) -> None:
        lat = sorted(self.ack_latencies_ms)
        p50 = lat[len(lat) // 2] if lat else float("nan")
        p99 = lat[min(len(lat) - 1, int(len(lat) * 0.99))] if lat else float("nan")
        print(
            f"t={elapsed_s:6.1f}s  sent/s={self.sent / interval_s:7.0f}  acked/s={self.acked / interval_s:7.0f}"
            f"  failed={self.failed}  in_queue={queue_len:5d}"
            f"  ack_p50={p50:5.1f}ms  ack_p99={p99:5.1f}ms  behind={behind_s:5.2f}s"
        )
        self.sent = self.acked = self.failed = 0
        self.ack_latencies_ms.clear()


def make_bad_payload(good: bytes, rng: random.Random) -> bytes:
    """Corrupt a valid event in one of a few realistic ways (for DLQ testing in Step 5)."""
    data = orjson.loads(good)
    kind = rng.choice(["unknown_action", "missing_field", "not_json"])
    if kind == "unknown_action":
        data["action"] = "teleport"
    elif kind == "missing_field":
        data.pop("user_id")
    else:
        return b"this is not json {"
    return orjson.dumps(data)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--rate", type=float, default=200, help="target events per second")
    p.add_argument("--duration", type=float, default=0, help="seconds to run (0 = until Ctrl-C)")
    p.add_argument("--users", type=int, default=5_000)
    p.add_argument("--items", type=int, default=20_000)
    p.add_argument("--user-skew", type=float, default=1.0, help="Zipf exponent for user activity")
    p.add_argument("--late-fraction", type=float, default=0.0, help="share of events with a past event_time")
    p.add_argument("--late-min-s", type=float, default=5.0, help="shortest delay of a late event")
    p.add_argument("--late-max-s", type=float, default=120.0, help="longest delay of a late event")
    p.add_argument("--bad-fraction", type=float, default=0.0, help="share of deliberately invalid events")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--topic", default=EVENTS_TOPIC)
    p.add_argument("--stats-interval", type=float, default=1.0)
    p.add_argument("--dry-run", action="store_true", help="print events instead of sending them")
    p.add_argument("--count", type=int, default=10, help="events to print with --dry-run")
    return p.parse_args()


def dry_run(sim: Simulation, count: int) -> None:
    for _ in range(count):
        print(encode(sim.next_event(now_ms())).decode())


def main() -> None:
    args = parse_args()
    sim = Simulation(SimConfig(
        n_users=args.users, n_items=args.items, user_skew=args.user_skew,
        late_fraction=args.late_fraction, late_min_s=args.late_min_s, late_max_s=args.late_max_s,
        seed=args.seed,
    ))
    if args.dry_run:
        dry_run(sim, args.count)
        return

    producer = Producer(PRODUCER_CONFIG)
    stats = Stats()
    bad_rng = random.Random(args.seed + 1)

    running = True

    def stop(_signum, _frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    interval = 1.0 / args.rate
    start = time.perf_counter()
    start_wall_ms = now_ms()       # the same moment, on the wall clock
    next_send = start              # when the next event is SCHEDULED to go out
    next_report = start + args.stats_interval
    deadline = start + args.duration if args.duration > 0 else float("inf")

    print(f"producing to '{args.topic}' at {args.rate:.0f} events/s "
          f"({args.users} users, {args.items} items). Ctrl-C to stop.")

    while running:
        now = time.perf_counter()
        if now >= deadline:
            break

        if now < next_send:
            # Ahead of schedule: serve delivery callbacks while we wait.
            producer.poll(min(next_send - now, 0.005))
        else:
            # Send every event that is due. If we fell behind, this catches up in a
            # burst instead of silently lowering the rate (see "behind" in the stats).
            due = min(int((now - next_send) / interval) + 1, 1_000)
            for _ in range(due):
                # Stamp the time this event was SCHEDULED to go out, not the time we
                # got round to it. If we fall behind, that delay then counts as
                # latency instead of silently vanishing (see "coordinated omission").
                scheduled_ms = start_wall_ms + int((next_send - start) * 1000)
                event = sim.next_event(scheduled_ms)
                payload = encode(event)
                if args.bad_fraction and bad_rng.random() < args.bad_fraction:
                    payload = make_bad_payload(payload, bad_rng)
                while True:
                    try:
                        producer.produce(
                            args.topic,
                            key=key_for(event.user_id),
                            value=payload,
                            # Kafka's record timestamp = when it HAPPENED. Flink reads
                            # this as event time by default (Step 9).
                            timestamp=event.event_time_ms,
                            on_delivery=stats.on_delivery,
                        )
                        break
                    except BufferError:
                        # Local queue is full: Kafka is slower than we are. This is
                        # backpressure. Wait for some deliveries, then retry.
                        producer.poll(0.05)
                stats.sent += 1
                stats.total_sent += 1
                next_send += interval
            producer.poll(0)  # trigger delivery callbacks without blocking

        if now >= next_report:
            behind = max(0.0, time.perf_counter() - next_send)
            stats.report(now - start, args.stats_interval, len(producer), behind)
            next_report += args.stats_interval

    print("stopping: flushing events still in the local queue...")
    remaining = producer.flush(15)
    elapsed = time.perf_counter() - start
    print(f"\nsummary: sent={stats.total_sent} acked={stats.total_acked} "
          f"failed={stats.total_failed} not_flushed={remaining} "
          f"avg_rate={stats.total_acked / elapsed:.0f}/s over {elapsed:.1f}s")
    total = sum(stats.per_partition.values()) or 1
    for partition in sorted(stats.per_partition):
        n = stats.per_partition[partition]
        print(f"  partition {partition}: {n:8d} events ({100 * n / total:4.1f}%)")
    if stats.total_failed or remaining:
        raise KafkaException(f"{stats.total_failed} failed, {remaining} not flushed")


if __name__ == "__main__":
    main()