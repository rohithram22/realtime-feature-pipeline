"""Stage 1: read events from Kafka, keep per-user rolling features up to date.

Run from the repo root:
    python -m stage1_consumer.consume                     # resume where the group left off
    python -m stage1_consumer.consume --sink memory       # keep features in memory only
    python -m stage1_consumer.consume --reset latest      # new group? start at the end
    python -m stage1_consumer.consume --group my-test     # a separate, independent group
    python -m stage1_consumer.consume --latency-log results/raw/run.csv   # for Step 7
"""
from __future__ import annotations

import argparse
import signal
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from pydantic import ValidationError

from common.config import DLQ_TOPIC, EVENTS_TOPIC, KAFKA_BOOTSTRAP
from common.schema import decode, now_ms
from stage1_consumer.features import FeatureState
from stage1_consumer.sinks import FeatureSink, MemorySink, RedisSink


def consumer_config(group: str, reset: str) -> dict:
    return {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": group,
        # Only used when this group has NO saved position for a partition.
        "auto.offset.reset": reset,
        # At-least-once: we tell the client which offsets are safe to commit
        # (store_offsets, after processing), and it commits those every second.
        "enable.auto.commit": True,
        "auto.commit.interval.ms": 1000,
        "enable.auto.offset.store": False,
        # Move only the partitions that must move during a rebalance.
        "partition.assignment.strategy": "cooperative-sticky",
        "client.id": "stage1-consumer",
    }


class DeadLetters:
    """Sends events we can't process to the DLQ topic, with the reason attached."""

    def __init__(self) -> None:
        self.producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "acks": "all"})
        self.sent = 0

    def send(self, msg, error: str) -> None:
        self.producer.produce(
            DLQ_TOPIC,
            key=msg.key(),
            value=msg.value(),  # the original bytes, untouched, so they can be replayed
            headers=[
                ("error", error[:500].encode()),
                ("source_topic", msg.topic().encode()),
                ("source_partition", str(msg.partition()).encode()),
                ("source_offset", str(msg.offset()).encode()),
            ],
        )
        self.producer.poll(0)
        self.sent += 1

    def close(self) -> None:
        self.producer.flush(10)


class Report:
    """Prints one line of health numbers per interval, plus a sample of features."""

    def __init__(self, consumer: Consumer, interval_s: float) -> None:
        self.consumer = consumer
        self.interval_s = interval_s
        self.next_at = time.monotonic() + interval_s
        self.processed = 0
        self.busy_s = 0.0                 # time spent processing (not waiting for data)
        self.freshness_ms: list[int] = []  # now - emit_time, at the moment features updated
        self.sink_ms: list[float] = []     # how long each batch write to the sink took

    def lag(self) -> int:
        """Messages in Kafka that this consumer hasn't processed yet."""
        total = 0
        assignment = self.consumer.assignment()
        if not assignment:
            return 0
        for tp in self.consumer.position(assignment):
            _low, high = self.consumer.get_watermark_offsets(tp, timeout=1, cached=False)
            if tp.offset >= 0:
                total += max(0, high - tp.offset)
        return total

    def maybe_print(self, state: FeatureState, dlq: DeadLetters) -> bool:
        """Print a stats line if the interval has passed. Returns True if it printed."""
        if time.monotonic() < self.next_at:
            return False
        self.next_at += self.interval_s
        fresh = sorted(self.freshness_ms)
        p50 = fresh[len(fresh) // 2] if fresh else 0
        p99 = fresh[min(len(fresh) - 1, int(len(fresh) * 0.99))] if fresh else 0
        per_event_us = 1e6 * self.busy_s / self.processed if self.processed else 0
        sink = sorted(self.sink_ms)
        sink_p99 = sink[min(len(sink) - 1, int(len(sink) * 0.99))] if sink else 0.0
        c = state.counts
        print(
            f"processed/s={self.processed / self.interval_s:7.0f}  lag={self.lag():7d}"
            f"  users={len(state.users):5d}  late={c['late']}  too_late={c['too_late']}"
            f"  dlq={dlq.sent}  cost={per_event_us:5.1f}us/event"
            f"  sink_p99={sink_p99:.1f}ms  freshness_p50={p50}ms p99={p99}ms"
        )
        self.processed, self.busy_s = 0, 0.0
        self.freshness_ms.clear()
        self.sink_ms.clear()
        return True

    def print_sample(self, state: FeatureState, n: int = 3) -> None:
        """Show the current features of the n most active users."""
        busiest = sorted(state.users, key=lambda u: state.users[u].plays, reverse=True)[:n]
        for f in (state.features(u, now_ms()) for u in busiest):
            print(f"   user {f['user_id']:>5}: plays_5m={f['plays_5m']:4d} plays_1h={f['plays_1h']:5d}"
                  f" skip_rate_1h={f['skip_rate_1h']} top_genre_1h={f['top_genre_1h']}"
                  f" ({f['top_genre_share_1h']}) avg_rating_1h={f['avg_rating_1h']}")


def on_assign(consumer, partitions):
    print(f"assigned:  {sorted(p.partition for p in partitions)}")


def on_revoke(consumer, partitions):
    print(f"revoked:   {sorted(p.partition for p in partitions)}")


def run(args: argparse.Namespace, sink: FeatureSink) -> None:
    consumer = Consumer(consumer_config(args.group, args.reset))
    consumer.subscribe([EVENTS_TOPIC], on_assign=on_assign, on_revoke=on_revoke)
    state = FeatureState()
    dlq = DeadLetters()
    report = Report(consumer, args.stats_interval)
    sample_every = max(1, round(args.sample_interval / args.stats_interval))
    reports = 0

    running = True

    def stop(_signum, _frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    # Optional per-event timing log for latency benchmarks: emit, received, visible (ms).
    latency_log = open(args.latency_log, "w", buffering=1 << 20) if args.latency_log else None
    print(f"consuming '{EVENTS_TOPIC}' as group '{args.group}' (reset={args.reset}). Ctrl-C to stop.")

    try:
        while running:
            # Take up to --batch-size messages at once, but never wait longer than the
            # batch timeout for it to fill: bigger batches = cheaper, smaller = fresher.
            msgs = consumer.consume(num_messages=args.batch_size, timeout=args.batch_timeout_ms / 1000)
            received_ms = now_ms()
            started = time.perf_counter()
            updated_users: set[int] = set()
            emit_times: list[int] = []

            for msg in msgs:
                err = msg.error()
                if err is not None:
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(err)
                try:
                    event = decode(msg.value()).model_dump()
                except (ValidationError, ValueError) as exc:
                    dlq.send(msg, f"{type(exc).__name__}: {exc}")
                else:
                    state.apply(event)
                    updated_users.add(event["user_id"])
                    emit_times.append(event["emit_time_ms"])
                # Processed (or dead-lettered): now it's safe to commit past it.
                consumer.store_offsets(message=msg)
                report.processed += 1

            if updated_users:
                # Coalesce: a user who appears 10 times in this batch is written once,
                # with features that already include all 10 events.
                t = now_ms()
                write_started = time.perf_counter()
                sink.write({u: state.features(u, t) for u in updated_users})
                report.sink_ms.append(1000 * (time.perf_counter() - write_started))
                # Freshness: how long ago each event entered the system, measured once
                # the write has finished, i.e. when its effect is visible to readers.
                visible_ms = now_ms()
                report.freshness_ms.extend(visible_ms - e for e in emit_times)
                if latency_log:
                    latency_log.write("".join(f"{e},{received_ms},{visible_ms}\n" for e in emit_times))
            report.busy_s += time.perf_counter() - started

            if report.maybe_print(state, dlq):
                reports += 1
                if reports % sample_every == 0:
                    report.print_sample(state)
    finally:
        print("stopping: committing offsets and leaving the group...")
        if latency_log:
            latency_log.close()
        dlq.close()
        sink.close()
        consumer.close()  # commits stored offsets, triggers a clean rebalance
        c = state.counts
        print(f"done. events ok={c['ok']} late={c['late']} too_late={c['too_late']} "
              f"dead-lettered={dlq.sent} users={len(state.users)}")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--group", default="stage1-features", help="consumer group id")
    p.add_argument("--reset", choices=["earliest", "latest"], default="earliest",
                   help="where a group with no saved offsets starts")
    p.add_argument("--sink", choices=["redis", "memory"], default="redis",
                   help="where features are written")
    p.add_argument("--batch-size", type=int, default=500, help="max messages taken per batch")
    p.add_argument("--batch-timeout-ms", type=float, default=5,
                   help="max time to wait for a batch to fill")
    p.add_argument("--latency-log", default=None,
                   help="write emit,received,visible timestamps per event to this CSV")
    p.add_argument("--stats-interval", type=float, default=1.0)
    p.add_argument("--sample-interval", type=float, default=5.0,
                   help="seconds between printing a sample of features")
    return p.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run(args, RedisSink() if args.sink == "redis" else MemorySink())