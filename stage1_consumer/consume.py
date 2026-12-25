"""Stage 1: read events from Kafka, keep per-user rolling features up to date.

Run from the repo root:
    python -m stage1_consumer.consume                     # resume where the group left off
    python -m stage1_consumer.consume --rebuild-minutes 60   # rebuild state from the last hour first
    python -m stage1_consumer.consume --sink memory       # keep features in memory only
    python -m stage1_consumer.consume --reset latest      # new group? start at the end
    python -m stage1_consumer.consume --group my-test     # a separate, independent group
    python -m stage1_consumer.consume --latency-log results/raw/run.csv   # for Step 7
"""
from __future__ import annotations

import argparse
import signal
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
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
        # (store_offsets, after the batch is written), and it commits them every second.
        "enable.auto.commit": True,
        "auto.commit.interval.ms": 1000,
        "enable.auto.offset.store": False,
        # Move only the partitions that must move during a rebalance.
        "partition.assignment.strategy": "cooperative-sticky",
        "client.id": "stage1-consumer",
    }


def plan_replay(resume_at: int, offset_at_start_time: int) -> tuple[int, int]:
    """Decide where to start reading one partition when rebuilding state.

    resume_at:            where normal processing should continue (the committed
                          offset, or the end of the partition for a new group)
    offset_at_start_time: Kafka's answer to "first offset at or after N minutes ago"
                          (-1 if every message is older than that)
    Returns (start, until): read from `start`; offsets below `until` are replay.
    """
    if 0 <= offset_at_start_time < resume_at:
        return offset_at_start_time, resume_at
    return resume_at, resume_at  # nothing to replay


class Replay:
    """Tracks partitions that are being re-read to rebuild state after a restart.

    While a partition replays, its events update state but are NOT written to the
    sink (the features would be incomplete) and their offsets are NOT stored (they
    were committed long ago). When a partition's replay ends, every user it touched
    is written once, with complete features.
    """

    def __init__(self) -> None:
        self.until: dict[int, int] = {}          # partition -> first offset of live data
        self.touched: dict[int, set[int]] = {}   # partition -> users updated during replay
        self.events = 0
        self.started_at = time.monotonic()

    @property
    def active(self) -> bool:
        return bool(self.until)

    def start(self, partition: int, until: int) -> None:
        self.until[partition] = until
        self.touched[partition] = set()
        self.started_at = time.monotonic()

    def is_replay(self, partition: int, offset: int) -> bool:
        until = self.until.get(partition)
        return until is not None and offset < until

    def finish_if_done(self, partition: int, offset: int) -> set[int] | None:
        """After processing `offset`: if that was the last replayed message,
        end replay for the partition and return the users to write."""
        until = self.until.get(partition)
        if until is not None and offset >= until - 1:
            del self.until[partition]
            return self.touched.pop(partition)
        return None

    def drop(self, partition: int) -> None:
        self.until.pop(partition, None)
        self.touched.pop(partition, None)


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

    def flush(self) -> None:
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

    def lag(self) -> int | None:
        """Messages in Kafka not yet processed, or None if Kafka can't be asked right now."""
        assignment = self.consumer.assignment()
        if not assignment:
            return 0
        total = 0
        try:
            for tp in self.consumer.position(assignment):
                _low, high = self.consumer.get_watermark_offsets(tp, timeout=1, cached=False)
                if tp.offset >= 0:
                    total += max(0, high - tp.offset)
        except KafkaException:
            return None  # e.g. the broker is restarting: reporting must never stop the real work
        return total

    def maybe_print(self, state: FeatureState, dlq: DeadLetters, replay: Replay) -> bool:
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
        replaying = f"  REPLAYING {sorted(replay.until)}" if replay.active else ""
        lag = self.lag()
        print(
            f"processed/s={self.processed / self.interval_s:7.0f}  lag={'?' if lag is None else lag:>7}"
            f"  users={len(state.users):5d}  late={c['late']}  too_late={c['too_late']}"
            f"  dlq={dlq.sent}  cost={per_event_us:5.1f}us/event"
            f"  sink_p99={sink_p99:.1f}ms  freshness_p50={p50}ms p99={p99}ms{replaying}"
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


def run(args: argparse.Namespace, sink: FeatureSink) -> None:
    consumer = Consumer(consumer_config(args.group, args.reset))
    state = FeatureState()
    dlq = DeadLetters()
    report = Report(consumer, args.stats_interval)
    replay = Replay()
    sample_every = max(1, round(args.sample_interval / args.stats_interval))
    reports = 0

    def on_assign(c: Consumer, partitions: list[TopicPartition]) -> None:
        print(f"assigned:  {sorted(p.partition for p in partitions)}")
        if not args.rebuild_minutes or not partitions:
            return  # let the client start each partition at its committed offset
        # Rebuild: start each partition N minutes back, so state covers the window.
        since_ms = now_ms() - int(args.rebuild_minutes * 60_000)
        committed = {tp.partition: tp.offset for tp in c.committed(partitions, timeout=10)}
        lookups = [TopicPartition(p.topic, p.partition, since_ms) for p in partitions]
        by_time = {tp.partition: tp.offset for tp in c.offsets_for_times(lookups, timeout=10)}
        plan = []
        for p in partitions:
            resume_at = committed[p.partition]
            if resume_at < 0:  # new group: "now" is the end of the partition
                resume_at = c.get_watermark_offsets(p, timeout=10)[1]
            start, until = plan_replay(resume_at, by_time[p.partition])
            plan.append(TopicPartition(p.topic, p.partition, start))
            if start < until:
                replay.start(p.partition, until)
                print(f"   partition {p.partition}: replaying offsets {start}..{until - 1} "
                      f"({until - start} events) before resuming")
        c.incremental_assign(plan)  # we chose the start offsets, so we assign them ourselves

    def on_revoke(c: Consumer, partitions: list[TopicPartition]) -> None:
        print(f"revoked:   {sorted(p.partition for p in partitions)}")
        for p in partitions:
            replay.drop(p.partition)

    consumer.subscribe([EVENTS_TOPIC], on_assign=on_assign, on_revoke=on_revoke)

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
            done_offsets: dict[tuple[str, int], int] = {}  # newest live offset per partition
            dead_lettered = False

            for msg in msgs:
                err = msg.error()
                if err is not None:
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(err)
                partition, offset = msg.partition(), msg.offset()
                replaying = replay.is_replay(partition, offset)
                try:
                    event = decode(msg.value()).model_dump()
                except (ValidationError, ValueError) as exc:
                    if not replaying:  # a replayed bad event was dead-lettered the first time
                        dlq.send(msg, f"{type(exc).__name__}: {exc}")
                        dead_lettered = True
                else:
                    state.apply(event)
                    if replaying:
                        replay.touched[partition].add(event["user_id"])
                        replay.events += 1
                    else:
                        updated_users.add(event["user_id"])
                        emit_times.append(event["emit_time_ms"])
                if not replaying:
                    done_offsets[(msg.topic(), partition)] = offset
                finished_users = replay.finish_if_done(partition, offset)
                if finished_users is not None:
                    updated_users |= finished_users
                    print(f"   partition {partition}: replay finished, writing "
                          f"{len(finished_users)} rebuilt users")
                    if not replay.active:
                        print(f"replay complete: {replay.events} events re-read in "
                              f"{time.monotonic() - replay.started_at:.1f}s")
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

            if done_offsets:
                if dead_lettered:
                    dlq.flush()  # make sure dead letters are safely in Kafka first
                # Only now, after the batch's results are written, is it safe to mark
                # these events as done. (+1: a committed offset means "next to read".)
                consumer.store_offsets(offsets=[
                    TopicPartition(topic, partition, offset + 1)
                    for (topic, partition), offset in done_offsets.items()
                ])
            report.busy_s += time.perf_counter() - started

            if report.maybe_print(state, dlq, replay):
                reports += 1
                if reports % sample_every == 0:
                    report.print_sample(state)
    finally:
        print("stopping: committing offsets and leaving the group...")
        if latency_log:
            latency_log.close()
        dlq.flush()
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
    p.add_argument("--rebuild-minutes", type=float, default=0,
                   help="on startup, re-read this many minutes of events to rebuild state")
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