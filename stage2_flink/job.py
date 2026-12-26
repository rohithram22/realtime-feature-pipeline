"""Stage 2: the same per-user features, computed by Apache Flink (PyFlink).

    Kafka (user-events)
      -> parse & validate        (bad events -> side output -> user-events-dlq)
      -> key by user_id          (Flink re-partitions the stream by user)
      -> FeatureFunction         (per-user state in Flink, checkpointed every 10 s;
                                  event-time timers slide quiet users' windows;
                                  far-too-late events -> side output -> DLQ)
      -> Redis                   (same keys as Stage 1, written in small batches)

The feature logic is Stage 1's UserWindow, unchanged: Flink changes WHERE the
state lives and how it survives failures, not WHAT the features mean.

Run from the repo root (stop the Stage 1 consumer first: one writer per key):
    python -m stage2_flink.job                        # first run: build state from the last hour
    python -m stage2_flink.job --restore latest       # restart from the newest checkpoint
Flink's web UI: http://localhost:8081 while the job runs.
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import orjson
import redis
from pyflink.common import Configuration, Duration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import (CheckpointingMode, KeyedProcessFunction, OutputTag, ProcessFunction,
                                RuntimeContext, StreamExecutionEnvironment)
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (KafkaOffsetResetStrategy, KafkaOffsetsInitializer,
                                                 KafkaRecordSerializationSchema, KafkaSink, KafkaSource)
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.datastream.time_domain import TimeDomain

from common.config import DLQ_TOPIC, EVENTS_TOPIC, KAFKA_BOOTSTRAP, REDIS_DB, REDIS_HOST, REDIS_PORT
from common.feature_store import TTL_SECONDS, key_for, to_redis
from common.schema import decode, now_ms
from stage1_consumer.features import UserWindow
from stage2_flink.timing import REFRESH_MS, lateness, next_refresh, refresh_action

ROOT = Path(__file__).resolve().parent.parent
JARS_DIR = ROOT / "jars"
CHECKPOINT_DIR = ROOT / "flink-checkpoints"
BAD_EVENTS = OutputTag("bad-events", Types.STRING())
TOO_LATE_EVENTS = OutputTag("too-late-events", Types.STRING())


# ---------------------------------------------------------------- operators
class ParseEvents(ProcessFunction):
    """JSON text -> validated event dict. Anything invalid goes to a side output."""

    def process_element(self, value: str, ctx: ProcessFunction.Context):
        try:
            yield decode(value.encode()).model_dump()
        except Exception as exc:  # noqa: BLE001 - any parse/validation failure is a bad event
            yield BAD_EVENTS, orjson.dumps({"error": f"{type(exc).__name__}: {exc}"[:500],
                                            "payload": value}).decode()


class RedisWriter:
    """Collects the latest features per user and writes them in one pipelined round trip."""

    def __init__(self, flush_ms: int, max_batch: int, latency_log: str | None) -> None:
        self.flush_ms, self.max_batch = flush_ms, max_batch
        self.client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB)
        self.pending: dict[int, dict] = {}
        self.deletes: set[int] = set()            # users whose features expired
        self.timings: list[tuple[int, int]] = []  # (emit_ms, received_ms) of buffered events
        self.oldest_ms: int | None = None
        self.log = open(latency_log, "w", buffering=1 << 20) if latency_log else None

    def add(self, user_id: int, features: dict, emit_ms: int | None, received_ms: int) -> None:
        self.pending[user_id] = features  # coalesce: only the newest version matters
        self.deletes.discard(user_id)
        if emit_ms is not None:           # timer refreshes have no event to time
            self.timings.append((emit_ms, received_ms))
        if self.oldest_ms is None:
            self.oldest_ms = received_ms

    def delete(self, user_id: int, now: int) -> None:
        self.pending.pop(user_id, None)
        self.deletes.add(user_id)
        if self.oldest_ms is None:
            self.oldest_ms = now

    def waiting(self) -> bool:
        return bool(self.pending or self.deletes)

    def due(self, now: int) -> bool:
        return self.waiting() and (len(self.pending) >= self.max_batch
                                   or now - (self.oldest_ms or now) >= self.flush_ms)

    def flush(self) -> None:
        if not self.waiting():
            return
        pipe = self.client.pipeline(transaction=False)
        for user_id, features in self.pending.items():
            pipe.hset(key_for(user_id), mapping=to_redis(features))
            pipe.expire(key_for(user_id), TTL_SECONDS)
        for user_id in self.deletes:
            pipe.delete(key_for(user_id))  # an hour of silence: the API serves defaults again
        pipe.execute()
        visible = now_ms()
        if self.log:
            self.log.write("".join(f"{e},{r},{visible}\n" for e, r in self.timings))
            self.log.flush()  # on disk now, so a benchmark can stop the job without losing rows
        self.pending.clear()
        self.deletes.clear()
        self.timings.clear()
        self.oldest_ms = None

    def close(self) -> None:
        self.flush()
        if self.log:
            self.log.close()
        self.client.close()


class FeatureFunction(KeyedProcessFunction):
    """Keeps one UserWindow per user in Flink-managed state and writes features to Redis.

    Flink calls process_element for one user at a time (the "current key"), and
    `self.window` automatically reads and writes THAT user's state.

    Two kinds of timer:
      * processing-time (wall clock): flush buffered Redis writes if traffic stops;
      * event-time (driven by the watermark): once a minute, slide a quiet user's window
        forward so their counts decay, and forget them entirely after an hour of silence.
    """

    def __init__(self, flush_ms: int, max_batch: int, latency_log: str | None,
                 idle_refresh: bool = True) -> None:
        self.flush_ms, self.max_batch, self.latency_log = flush_ms, max_batch, latency_log
        self.idle_refresh = idle_refresh

    def open(self, runtime_context: RuntimeContext) -> None:
        self.window = runtime_context.get_state(
            ValueStateDescriptor("user-window", Types.PICKLED_BYTE_ARRAY()))
        log = None
        if self.latency_log:  # one file per parallel copy of this operator
            log = f"{self.latency_log}.{runtime_context.get_index_of_this_subtask()}"
        self.writer = RedisWriter(self.flush_ms, self.max_batch, log)
        self.flush_timer_at: int | None = None
        # Counters appear in the Flink web UI (job -> features -> Metrics).
        metrics = runtime_context.get_metrics_group()
        self.late_counter = metrics.counter("late_events")
        self.too_late_counter = metrics.counter("too_late_events")
        self.expired_counter = metrics.counter("expired_users")

    def _schedule_flush(self, ctx, now: int) -> None:
        if self.writer.due(now):
            self.writer.flush()
        elif self.writer.waiting() and self.flush_timer_at is None:
            # Make sure a quiet stream still gets flushed: wake up in flush_ms.
            self.flush_timer_at = now + self.flush_ms
            ctx.timer_service().register_processing_time_timer(self.flush_timer_at)

    def process_element(self, event: dict, ctx: KeyedProcessFunction.Context):
        received = now_ms()
        event_ms = event["event_time_ms"]
        verdict = lateness(event_ms, ctx.timer_service().current_watermark())
        if verdict == "too_late":
            # Older than watermark - 1 hour: it can't change any window, so set it aside.
            self.too_late_counter.inc()
            yield TOO_LATE_EVENTS, orjson.dumps({
                "error": "too late: event time is more than 1 hour behind the watermark",
                "watermark_ms": ctx.timer_service().current_watermark(),
                "payload": event,
            }).decode()
            return
        if verdict == "late":
            self.late_counter.inc()  # behind the watermark, but still inside the hour: counted

        window = self.window.value() or UserWindow()
        window.add(event["action"], event["genre"], event.get("rating"),
                   event_ms, event["emit_time_ms"])
        self.window.update(window)  # hand the changed state back to Flink

        self.writer.add(event["user_id"], window.features(event["user_id"], received),
                        event["emit_time_ms"], received)
        self._schedule_flush(ctx, received)
        if self.idle_refresh:
            ctx.timer_service().register_event_time_timer(next_refresh(event_ms))

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext):
        now = now_ms()
        if ctx.time_domain() == TimeDomain.PROCESSING_TIME:  # the flush wake-up
            self.flush_timer_at = None
            self.writer.flush()
            return

        # Event-time timer: the watermark has passed `timestamp` for this user.
        window = self.window.value()
        if window is None:
            return
        user_id = ctx.get_current_key()
        last_activity = getattr(window, "last_activity_ms", window.latest_event_ms)
        if refresh_action(last_activity, timestamp) == "expire":
            self.window.clear()               # free the state: Flink's own clean-up of idle keys
            self.writer.delete(user_id, now)
            self.expired_counter.inc()
        else:
            window.advance_to(timestamp)      # "it is now `timestamp`" for this user
            self.window.update(window)
            self.writer.add(user_id, window.features(user_id, now), None, now)
            ctx.timer_service().register_event_time_timer(timestamp + REFRESH_MS)
        self._schedule_flush(ctx, now)
        yield from ()

    def close(self) -> None:
        self.writer.close()


# ---------------------------------------------------------------- wiring
def build(env: StreamExecutionEnvironment, events, args: argparse.Namespace):
    """Attach the pipeline to a stream of JSON strings. Returns the dead-letter stream.

    Every stateful operator gets a fixed uid. Flink matches saved state to operators by
    uid, so with fixed uids a checkpoint still restores after the code changes.
    """
    parsed = (events
              .process(ParseEvents(), output_type=Types.PICKLED_BYTE_ARRAY())
              .name("parse").uid("parse"))
    features = (parsed
                .key_by(lambda e: e["user_id"], key_type=Types.LONG())
                .process(FeatureFunction(args.flush_ms, args.max_batch, args.latency_log,
                                         args.idle_refresh),
                         output_type=Types.STRING())
                .name("features").uid("features"))
    return parsed.get_side_output(BAD_EVENTS).union(features.get_side_output(TOO_LATE_EVENTS))


def latest_checkpoint(checkpoint_dir: Path = CHECKPOINT_DIR) -> str:
    """Newest completed checkpoint (a chk-N folder with a _metadata file)."""
    found = sorted(checkpoint_dir.glob("*/chk-*/_metadata"), key=lambda p: p.stat().st_mtime)
    if not found:
        raise SystemExit(f"no completed checkpoint under {checkpoint_dir}")
    return found[-1].parent.as_uri()


def make_env(args: argparse.Namespace) -> StreamExecutionEnvironment:
    config = Configuration()
    jars = sorted(JARS_DIR.glob("flink-sql-connector-kafka-*.jar"))
    if not jars:
        raise SystemExit("Kafka connector jar missing: run `make flink-setup` first")
    config.set_string("pipeline.jars", ";".join(j.as_uri() for j in jars))
    config.set_string("rest.port", "8081")                      # web UI
    # Run Flink's Python workers with this same interpreter (our .venv, with our packages).
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)
    # Checkpoints: where, and keep them when the job stops so we can restart from one.
    config.set_string("execution.checkpointing.dir", args.checkpoint_dir.resolve().as_uri())
    config.set_string("execution.checkpointing.externalized-checkpoint-retention",
                      "RETAIN_ON_CANCELLATION")
    config.set_string("state.checkpoints.num-retained", "3")
    # Latency knobs (the same "batch vs. wait" trade-off as Stage 1):
    config.set_string("python.fn-execution.bundle.time", str(args.bundle_ms))  # Java <-> Python batches
    config.set_string("python.fn-execution.bundle.size", "1000")
    if args.restore:
        path = latest_checkpoint(args.checkpoint_dir) if args.restore == "latest" else args.restore
        config.set_string("execution.state-recovery.path", path)
        print(f"restoring state and Kafka offsets from {path}")

    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(args.parallelism)
    env.set_buffer_timeout(args.buffer_timeout_ms)  # network buffers flush at least this often
    env.enable_checkpointing(args.checkpoint_ms, CheckpointingMode.EXACTLY_ONCE)
    return env


def kafka_source(args: argparse.Namespace) -> KafkaSource:
    if args.start == "hour-ago":
        start = KafkaOffsetsInitializer.timestamp(now_ms() - 3_600_000)
    elif args.start == "latest":
        start = KafkaOffsetsInitializer.latest()
    else:  # committed: resume from this group's committed offsets, else latest
        start = KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.LATEST)
    return (KafkaSource.builder()
            .set_bootstrap_servers(KAFKA_BOOTSTRAP)
            .set_topics(EVENTS_TOPIC)
            .set_group_id(args.group)
            .set_starting_offsets(start)       # ignored when restoring: the checkpoint wins
            .set_value_only_deserializer(SimpleStringSchema())
            .build())


def dlq_sink() -> KafkaSink:
    return (KafkaSink.builder()
            .set_bootstrap_servers(KAFKA_BOOTSTRAP)
            .set_record_serializer(KafkaRecordSerializationSchema.builder()
                                   .set_topic(DLQ_TOPIC)
                                   .set_value_serialization_schema(SimpleStringSchema())
                                   .build())
            .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .build())


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--start", choices=["hour-ago", "latest", "committed"], default="hour-ago",
                   help="where a fresh job (not --restore) starts reading")
    p.add_argument("--restore", default=None, help="'latest' or a checkpoint URI to restore from")
    p.add_argument("--group", default="stage2-flink")
    p.add_argument("--parallelism", type=int, default=3)
    p.add_argument("--checkpoint-ms", type=int, default=10_000)
    p.add_argument("--checkpoint-dir", type=Path, default=CHECKPOINT_DIR,
                   help="where checkpoints go (benchmarks use their own, so --restore stays clean)")
    p.add_argument("--flush-ms", type=int, default=5, help="max time features wait before a Redis write")
    p.add_argument("--max-batch", type=int, default=500, help="flush once this many users are waiting")
    p.add_argument("--bundle-ms", type=int, default=5, help="max time records wait to cross Java <-> Python")
    p.add_argument("--buffer-timeout-ms", type=int, default=5, help="max time records wait in network buffers")
    p.add_argument("--latency-log", default=None, help="per-event timing CSV prefix (Step 11)")
    p.add_argument("--idle-refresh", action=argparse.BooleanOptionalAction, default=True,
                   help="slide quiet users' windows forward with event-time timers")
    p.add_argument("--max-out-of-order-s", type=int, default=5,
                   help="how far behind the newest event the watermark trails")
    return p.parse_args(argv)


def main() -> None:
    args = parse_args()
    env = make_env(args)
    watermarks = (WatermarkStrategy
                  # Event time = the Kafka record timestamp (the generator set it to event_time_ms).
                  # The watermark trails the newest event by this much: "we've probably seen
                  # everything older than this".
                  .for_bounded_out_of_orderness(Duration.of_seconds(args.max_out_of_order_s))
                  # A partition with no traffic for 30 s stops holding the watermark back.
                  .with_idleness(Duration.of_seconds(30)))
    events = env.from_source(kafka_source(args), watermarks, "kafka: user-events").uid("kafka-source")
    build(env, events, args).sink_to(dlq_sink()).name("dead letters").uid("dlq-sink")
    print(f"submitting Stage 2 (parallelism {args.parallelism}, checkpoint every "
          f"{args.checkpoint_ms // 1000}s). Web UI: http://localhost:8081   Ctrl-C to stop.")
    started = time.monotonic()
    try:
        env.execute("stage2-features")
    except KeyboardInterrupt:
        print(f"\nstopped after {time.monotonic() - started:.0f}s; checkpoints kept in {args.checkpoint_dir}")


if __name__ == "__main__":
    main()
