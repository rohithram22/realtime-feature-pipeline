"""Turn per-event timing logs into latency numbers, tables and a chart.

A timing log is a CSV written by the consumer (--latency-log), one row per event:
    emit_ms, received_ms, visible_ms
  emit_ms     when the generator was scheduled to send the event
  received_ms when the consumer got the batch containing it from Kafka
  visible_ms  when that batch's features had been written to Redis
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np

TARGET_MS = 500


@dataclass
class RunResult:
    rate: float                 # events/s we asked the generator for
    batch_timeout_ms: float     # consumer setting used for this run
    events: int                 # events inside the measured window
    achieved_rate: float        # events/s actually measured
    p50: float
    p95: float
    p99: float
    max: float
    to_consumer_p50: float      # emit -> received: producer batching, broker, fetch, batch wait
    to_consumer_p99: float
    in_consumer_p50: float      # received -> visible: processing + Redis write
    in_consumer_p99: float
    max_behind_s: float         # generator's worst schedule slip (0 = kept up)

    @property
    def met_target(self) -> bool:
        return self.p99 < TARGET_MS

    def as_dict(self) -> dict:
        return {**asdict(self), "met_target": self.met_target}


def load_log(path: Path) -> np.ndarray:
    if not path.exists() or path.stat().st_size == 0:
        return np.empty((0, 3), dtype=np.int64)
    return np.loadtxt(path, delimiter=",", dtype=np.int64, ndmin=2)


def analyze(rows: np.ndarray, rate: float, batch_timeout_ms: float, warmup_s: float,
            duration_s: float, max_behind_s: float = 0.0) -> RunResult:
    """Keep only events emitted inside [start + warmup, start + warmup + duration]."""
    if len(rows) == 0:
        raise ValueError("no events were recorded: is the consumer reading the topic?")
    start = rows[:, 0].min() + warmup_s * 1000
    end = start + duration_s * 1000
    window = rows[(rows[:, 0] >= start) & (rows[:, 0] < end)]
    if len(window) == 0:
        raise ValueError("no events inside the measured window")

    emit, received, visible = window[:, 0], window[:, 1], window[:, 2]
    total = visible - emit
    to_consumer = received - emit
    in_consumer = visible - received
    p = lambda a, q: float(np.percentile(a, q))
    return RunResult(
        rate=rate, batch_timeout_ms=batch_timeout_ms, events=int(len(window)),
        achieved_rate=len(window) / duration_s,
        p50=p(total, 50), p95=p(total, 95), p99=p(total, 99), max=float(total.max()),
        to_consumer_p50=p(to_consumer, 50), to_consumer_p99=p(to_consumer, 99),
        in_consumer_p50=p(in_consumer, 50), in_consumer_p99=p(in_consumer, 99),
        max_behind_s=max_behind_s,
    )


def markdown_table(results: list[RunResult]) -> str:
    lines = [
        "| Target rate (ev/s) | Achieved (ev/s) | Batch wait (ms) | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) "
        "| To consumer p50 / p99 | In consumer p50 / p99 | < 500 ms p99 |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|",
    ]
    for r in results:
        lines.append(
            f"| {r.rate:,.0f} | {r.achieved_rate:,.0f} | {r.batch_timeout_ms:.0f} | {r.p50:.0f} | {r.p95:.0f} "
            f"| {r.p99:.0f} | {r.max:.0f} | {r.to_consumer_p50:.0f} / {r.to_consumer_p99:.0f} "
            f"| {r.in_consumer_p50:.0f} / {r.in_consumer_p99:.0f} | {'yes' if r.met_target else 'no'} |"
        )
    return "\n".join(lines)


def chart(results: list[RunResult], path: Path, title: str) -> None:
    """p50/p95/p99 against whichever setting varied between runs (rate or batch wait)."""
    import matplotlib
    matplotlib.use("Agg")  # draw to a file; no screen needed
    import matplotlib.pyplot as plt

    by_rate = len({r.rate for r in results}) > 1
    xs = [r.rate if by_rate else r.batch_timeout_ms for r in results]
    fig, ax = plt.subplots(figsize=(7, 4.2), dpi=150)
    for label, key, style in (("p50", "p50", "-o"), ("p95", "p95", "-s"), ("p99", "p99", "-^")):
        ax.plot(xs, [getattr(r, key) for r in results], style, label=label, linewidth=1.6, markersize=4)
    ax.axhline(TARGET_MS, color="#B03A2E", linestyle="--", linewidth=1, label="500 ms target")
    if by_rate:
        ax.set_xscale("log")
        ax.set_xlabel("events per second (log scale)")
    else:
        ax.set_xlabel("consumer batch wait (ms)")
    ax.set_yscale("log")
    ax.set_ylabel("end-to-end latency (ms, log scale)")
    ax.set_title(title, fontsize=11)
    ax.grid(True, which="both", alpha=0.25)
    ax.legend(frameon=False, fontsize=9)
    fig.tight_layout()
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path)
    plt.close(fig)