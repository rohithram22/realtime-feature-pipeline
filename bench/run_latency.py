"""Benchmark Stage 1 end to end: generator -> Kafka -> consumer -> Redis.

For each combination of rate and batch wait it:
  1. starts a fresh consumer (new group, reading only new events) that logs timings,
  2. runs the generator at that rate for warmup + duration seconds,
  3. lets the consumer drain, stops it, and analyses the events from the
     measured window (the warm-up seconds are thrown away).

Stop any other consumer and generator first, so they don't compete for the CPU.

Examples (run from the repo root):
    python -m bench.run_latency                                    # default rate sweep
    python -m bench.run_latency --rates 1000 --batch-timeouts 5 20 50 100 --name batch_wait
"""
from __future__ import annotations

import argparse
import json
import re
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

from bench.latency import analyze, chart, load_log, markdown_table

RESULTS = Path("results")
RAW = RESULTS / "raw"
READY = re.compile(r"assigned:\s+\[\d")
BEHIND = re.compile(r"behind=\s*([\d.]+)s")


def start_consumer(log_path: Path, batch_timeout_ms: float, group: str) -> subprocess.Popen:
    cmd = [
        sys.executable, "-u", "-m", "stage1_consumer.consume",
        "--group", group, "--reset", "latest",
        "--latency-log", str(log_path),
        "--batch-timeout-ms", str(batch_timeout_ms),
        "--stats-interval", "5", "--sample-interval", "100000",
    ]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for line in proc.stdout:  # wait until Kafka has given it partitions
        if READY.search(line):
            break
    else:
        raise RuntimeError(f"consumer exited before it was ready (code {proc.wait()})")
    # Keep reading its output in the background so the pipe never fills up and blocks it.
    threading.Thread(target=lambda: [None for _ in proc.stdout], daemon=True).start()
    time.sleep(2)  # let it settle on the end of the topic
    return proc


def run_generator(rate: float, seconds: float, warmup_s: float) -> float:
    """Run the generator; return its worst 'behind' after warm-up."""
    cmd = [sys.executable, "-u", "-m", "generator.produce", "--rate", str(rate), "--duration", str(seconds)]
    out = subprocess.run(cmd, capture_output=True, text=True, check=True).stdout
    behind = [float(m) for m in BEHIND.findall(out)]
    return max(behind[int(warmup_s):], default=0.0)  # one stats line per second


def stop(proc: subprocess.Popen) -> None:
    proc.send_signal(signal.SIGINT)  # same as Ctrl-C: clean shutdown, files flushed
    try:
        proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        proc.kill()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--rates", type=float, nargs="+", default=[100, 500, 1000, 2500, 5000, 10000])
    p.add_argument("--batch-timeouts", type=float, nargs="+", default=[5])
    p.add_argument("--duration", type=float, default=30, help="measured seconds per run")
    p.add_argument("--warmup", type=float, default=5, help="seconds discarded at the start")
    p.add_argument("--name", default="rate_sweep", help="output file prefix in results/")
    args = p.parse_args()

    RAW.mkdir(parents=True, exist_ok=True)
    results = []
    for batch_timeout in args.batch_timeouts:
        for rate in args.rates:
            tag = f"{args.name}_r{rate:g}_b{batch_timeout:g}"
            log_path = RAW / f"{tag}.csv"
            print(f"\n== rate {rate:,.0f}/s, batch wait {batch_timeout:g} ms ==")
            consumer = start_consumer(log_path, batch_timeout, group=f"bench-{tag}-{int(time.time())}")
            try:
                max_behind = run_generator(rate, args.warmup + args.duration, args.warmup)
                time.sleep(3)  # let the consumer finish the last events
            finally:
                stop(consumer)
            result = analyze(load_log(log_path), rate, batch_timeout, args.warmup, args.duration, max_behind)
            results.append(result)
            print(f"   achieved {result.achieved_rate:,.0f}/s   p50={result.p50:.0f}ms  "
                  f"p95={result.p95:.0f}ms  p99={result.p99:.0f}ms  max={result.max:.0f}ms  "
                  f"generator behind={result.max_behind_s:.2f}s")

    table = markdown_table(results)
    (RESULTS / f"latency_{args.name}.json").write_text(json.dumps([r.as_dict() for r in results], indent=2))
    (RESULTS / f"latency_{args.name}.md").write_text(table + "\n")
    chart(results, RESULTS / f"latency_{args.name}.png", f"Stage 1 end-to-end latency ({args.name})")
    print("\n" + table)
    print(f"\nwrote results/latency_{args.name}.json, .md and .png")


if __name__ == "__main__":
    main()