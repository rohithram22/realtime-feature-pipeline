import numpy as np
import pytest

from bench.latency import analyze, chart, load_logs, markdown_table


def fake_log(n: int = 10_000, rate: float = 1000, latency_ms: float = 40, seed: int = 0) -> np.ndarray:
    """Events every 1/rate seconds; 30% of each latency before the consumer, 70% inside it."""
    rng = np.random.default_rng(seed)
    emit = 1_800_000_000_000 + (np.arange(n) * 1000 / rate).astype(np.int64)
    total = rng.exponential(latency_ms, n).astype(np.int64)
    received = emit + (total * 0.3).astype(np.int64)
    visible = emit + total
    return np.column_stack([emit, received, visible])


def test_warmup_is_discarded_and_window_respected():
    rows = fake_log(n=10_000, rate=1000)  # 10 seconds of events
    r = analyze(rows, rate=1000, batch_timeout_ms=50, warmup_s=2, duration_s=5)
    assert r.events == 5_000
    assert r.achieved_rate == pytest.approx(1000)


def test_percentiles_are_ordered_and_stages_add_up():
    r = analyze(fake_log(), 1000, 50, warmup_s=1, duration_s=8)
    assert r.p50 <= r.p95 <= r.p99 <= r.max
    assert r.to_consumer_p50 < r.p50
    assert r.in_consumer_p50 < r.p50


def test_warmup_spike_does_not_pollute_results():
    rows = fake_log(n=10_000, rate=1000, latency_ms=20)
    rows[:1000, 2] += 5_000  # first second: a 5-second startup stall
    r = analyze(rows, 1000, 50, warmup_s=2, duration_s=7)
    assert r.max < 1_000


def test_target_flag():
    fast = analyze(fake_log(latency_ms=20), 1000, 50, 1, 8)
    slow = analyze(fake_log(latency_ms=400), 1000, 50, 1, 8)
    assert fast.met_target and not slow.met_target


def test_empty_log_is_a_clear_error():
    with pytest.raises(ValueError, match="no events"):
        analyze(np.empty((0, 3), dtype=np.int64), 1000, 50, 1, 5)


def test_table_and_chart(tmp_path):
    results = [analyze(fake_log(rate=r, n=int(r * 10)), r, 50, 1, 8) for r in (100, 1000, 5000)]
    table = markdown_table(results)
    assert table.count("\n") == len(results) + 1
    out = tmp_path / "chart.png"
    chart(results, out, "test")
    assert out.stat().st_size > 10_000


def test_per_subtask_logs_are_combined(tmp_path):
    prefix = tmp_path / "run.csv"
    rows = fake_log(n=3_000)
    for i, part in enumerate(np.array_split(rows, 3)):  # what Flink writes: run.csv.0, .1, .2
        np.savetxt(f"{prefix}.{i}", part, fmt="%d", delimiter=",")
    combined = load_logs(prefix)
    assert len(combined) == 3_000
    assert sorted(combined[:, 0]) == sorted(rows[:, 0])


def test_two_engines_in_one_table_and_chart(tmp_path):
    results = [analyze(fake_log(rate=r, n=int(r * 10), latency_ms=ms), r, 5, 1, 8, engine=e)
               for e, ms in (("stage1", 20), ("flink", 60)) for r in (100, 1000)]
    table = markdown_table(results)
    assert "| stage1 |" in table and "| flink |" in table
    out = tmp_path / "engines.png"
    chart(results, out, "engines")
    assert out.stat().st_size > 10_000
