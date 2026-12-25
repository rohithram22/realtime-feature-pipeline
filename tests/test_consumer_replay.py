"""Drive the real consumer loop against an in-memory imitation of Kafka, to check
the failure-handling logic: replay on restart, offset storing, and dead letters."""
import argparse
import os
import signal

from confluent_kafka import TopicPartition

import stage1_consumer.consume as consume
from common.schema import UserEvent, encode, now_ms
from stage1_consumer.features import FeatureState
from stage1_consumer.sinks import MemorySink

MIN = 60_000


class FakeMsg:
    def __init__(self, partition, offset, value, ts):
        self._p, self._o, self._v, self._ts = partition, offset, value, ts

    def error(self): return None
    def topic(self): return "user-events"
    def partition(self): return self._p
    def offset(self): return self._o
    def value(self): return self._v
    def key(self): return b"k"
    def timestamp(self): return (1, self._ts)


class FakeKafka:
    """Three partitions of messages, a committed offset per partition, and enough of
    the Consumer API for consume.run(). Stops the run once every message is read."""

    def __init__(self, logs, committed):
        self.logs, self.committed_offsets = logs, committed
        self.position = {}
        self.stored = {}
        self.sink_writes_during_replay = 0
        self.idle_polls = 0

    # --- the Consumer interface used by consume.py ---
    def __call__(self, config):
        return self

    def subscribe(self, topics, on_assign, on_revoke):
        self.on_assign = on_assign

    def committed(self, partitions, timeout):
        return [TopicPartition("user-events", p.partition, self.committed_offsets[p.partition])
                for p in partitions]

    def offsets_for_times(self, partitions, timeout):
        out = []
        for p in partitions:
            log = self.logs[p.partition]
            first = next((m.offset() for m in log if m.timestamp()[1] >= p.offset), -1)
            out.append(TopicPartition("user-events", p.partition, first))
        return out

    def get_watermark_offsets(self, tp, timeout=None, cached=False):
        return 0, len(self.logs[tp.partition])

    def incremental_assign(self, partitions):
        for p in partitions:
            self.position[p.partition] = p.offset

    def assignment(self):
        return []

    def consume(self, num_messages, timeout):
        if not self.position:  # first call: the group hands us all partitions
            self.on_assign(self, [TopicPartition("user-events", p) for p in self.logs])
            for p in self.logs:  # (no rebuild: start at the committed offset)
                self.position.setdefault(p, self.committed_offsets[p])
        batch = []
        for p, log in self.logs.items():
            start = self.position[p]
            batch.extend(log[start:start + 50])
            self.position[p] = min(len(log), start + 50)
        if not batch:
            self.idle_polls += 1
            if self.idle_polls > 2:
                os.kill(os.getpid(), signal.SIGINT)
        return batch

    def store_offsets(self, offsets):
        for tp in offsets:
            assert tp.offset >= self.committed_offsets[tp.partition], "offset moved backwards"
            self.stored[tp.partition] = tp.offset

    def close(self):
        pass


class FakeDLQ:
    sent = 0

    def send(self, msg, error):
        FakeDLQ.sent += 1

    def flush(self):
        pass


def build_logs(start_ms, end_ms, step_ms=20_000, bad_every=0):
    """Events for users 0..8 (user u lives in partition u % 3), one per step."""
    logs = {0: [], 1: [], 2: []}
    t, i = start_ms, 0
    while t < end_ms:
        user = i % 9
        p = user % 3
        if bad_every and i % bad_every == 0:
            value = b"not json"
        else:
            value = encode(UserEvent(user_id=user, item_id=1, genre="rock", action="play",
                                     session_id="s", event_time_ms=t, emit_time_ms=t))
        logs[p].append(FakeMsg(p, len(logs[p]), value, t))
        t += step_ms // 9
        i += 1
    return logs


def run_with(fake, rebuild_minutes, monkeypatch):
    monkeypatch.setattr(consume, "Consumer", fake)
    monkeypatch.setattr(consume, "DeadLetters", FakeDLQ)
    args = argparse.Namespace(group="g", reset="earliest", rebuild_minutes=rebuild_minutes,
                              batch_size=500, batch_timeout_ms=5, latency_log=None,
                              stats_interval=1000, sample_interval=1000)
    sink = MemorySink()
    consume.run(args, sink)
    return sink


def test_plan_replay():
    assert consume.plan_replay(resume_at=100, offset_at_start_time=40) == (40, 100)
    assert consume.plan_replay(100, -1) == (100, 100)    # nothing in the window
    assert consume.plan_replay(100, 120) == (100, 100)   # window starts after our position


def test_rebuild_restores_the_same_features_as_never_crashing(monkeypatch):
    now = now_ms()
    logs = build_logs(now - 90 * MIN, now)
    committed = {p: int(len(log) * 0.8) for p, log in logs.items()}  # crashed 80% through
    sink = run_with(FakeKafka(logs, committed), rebuild_minutes=60, monkeypatch=monkeypatch)

    # Reference: a consumer that saw every event from the last hour, never restarting.
    since = now - 60 * MIN
    reference = FeatureState()
    for log in logs.values():
        for m in log:
            if m.timestamp()[1] >= since:
                reference.apply(UserEvent.model_validate_json(m.value()).model_dump())
    for user in range(9):
        got = {k: v for k, v in sink.latest[user].items() if k != "computed_at_ms"}
        want = {k: v for k, v in reference.features(user, 0).items() if k != "computed_at_ms"}
        assert got == want


def test_without_rebuild_features_only_cover_events_after_the_restart(monkeypatch):
    now = now_ms()
    logs = build_logs(now - 90 * MIN, now)
    committed = {p: int(len(log) * 0.8) for p, log in logs.items()}
    sink = run_with(FakeKafka(logs, committed), rebuild_minutes=0, monkeypatch=monkeypatch)
    expected_plays = sum(len(log) - committed[p] for p, log in logs.items())
    assert sum(f["plays_1h"] for f in sink.latest.values()) == expected_plays  # undercount


def test_replay_never_moves_offsets_backwards_or_resends_dead_letters(monkeypatch):
    now = now_ms()
    logs = build_logs(now - 90 * MIN, now, bad_every=50)
    committed = {p: int(len(log) * 0.8) for p, log in logs.items()}
    fake = FakeKafka(logs, committed)
    FakeDLQ.sent = 0
    run_with(fake, rebuild_minutes=60, monkeypatch=monkeypatch)  # store_offsets asserts no rewind
    live_bad = sum(1 for p, log in logs.items() for m in log[committed[p]:] if m.value() == b"not json")
    assert FakeDLQ.sent == live_bad
    assert fake.stored == {p: len(log) for p, log in logs.items()}  # fully caught up