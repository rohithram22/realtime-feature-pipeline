"""Benchmark end to end: generator -> Kafka -> Stage 1 consumer or Stage 2 Flink job -> Redis.

For each engine, batch wait and rate it:
  1. starts a fresh reader (new consumer group, reading only new events) that logs timings,
  2. runs the generator at that rate for warmup + duration seconds,
  3. lets the reader drain, stops it, and analyses the events from the
     measured window (the warm-up seconds are thrown away).

"Batch wait" is Stage 1's --batch-timeout-ms and Stage 2's --flush-ms: the longest
features may sit in a buffer before the Redis write.

Stop every other consumer, Flink job and generator first, so they don't compete for the CPU.

Examples (run from the repo root):
    python -m bench.run_latency                                        # Stage 1 rate sweep
    python -m bench.run_latency --engines stage1 flink --batch-timeouts 5 --name engines
    python -m bench.run_latency --engines flink --rates 1000 --name flink_no_ckpt \\
        --flink-args "--checkpoint-ms 600000"
"""
from __future__ import annotations

import argparse
import json
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

from bench.latency import analyze, chart, load_logs, markdown_table

RESULTS = Path("results")
RAW = RESULTS / "raw"
READY = re.compile(r"assigned:\s+\[\d")
BEHIND = re.compile(r"behind=\s*([\d.]+)s")
FLINK_REST = "http://127.0.0.1:8081"


def drain_output(proc: subprocess.Popen) -> None:
    """Keep reading a child's output in the background so the pipe never fills up and blocks it."""
    threading.Thread(target=lambda: [None for _ in proc.stdout], daemon=True).start()


# ---------------------------------------------------------------- Stage 1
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
    drain_output(proc)
    time.sleep(2)  # let it settle on the end of the topic
    return proc


# ---------------------------------------------------------------- Stage 2
def rest(path: str):
    with urllib.request.urlopen(FLINK_REST + path, timeout=2) as resp:
        return json.load(resp)


def port_open(port: int = 8081) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def start_flink(log_prefix: Path, batch_timeout_ms: float, group: str, ckpt_dir: Path,
                extra: list[str], timeout_s: float = 180) -> subprocess.Popen:
    if port_open():
        raise SystemExit("something is already on port 8081: stop the other Flink job first")
    cmd = [
        sys.executable, "-u", "-m", "stage2_flink.job",
        "--start", "latest", "--group", group,
        "--latency-log", str(log_prefix),
        "--flush-ms", f"{batch_timeout_ms:g}",
        "--checkpoint-dir", str(ckpt_dir),
        *extra,
    ]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    drain_output(proc)
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:  # wait until every operator of the job is RUNNING
        if proc.poll() is not None:
            raise RuntimeError(f"Flink job exited before it was ready (code {proc.returncode})")
        try:
            jobs = [j for j in rest("/jobs/overview")["jobs"] if j["state"] == "RUNNING"]
            if jobs and all(v["status"] == "RUNNING" for v in rest(f"/jobs/{jobs[0]['jid']}")["vertices"]):
                break
        except OSError:
            pass  # web UI not up yet
        time.sleep(1)
    else:
        stop_flink(proc)
        raise RuntimeError("Flink job did not reach RUNNING in time")
    time.sleep(5)  # let the Kafka source find its partitions and the Python workers warm up
    return proc


def stop_flink(proc: subprocess.Popen) -> None:
    stop(proc)
    # The JVM side (PythonGatewayServer) can outlive the Python process; make sure it's gone.
    subprocess.run(["pkill", "-f", "PythonGatewayServer"], check=False)
    for _ in range(30):  # wait for port 8081 to free up before the next run
        if not port_open():
            return
        time.sleep(1)


def wait_until_quiet(log_prefix: Path, quiet_s: float = 3, max_s: float = 120) -> None:
    """Flink writes its log as it goes: wait until the files stop growing (it has caught up)."""
    def size() -> int:
        return sum(p.stat().st_size for p in log_prefix.parent.glob(log_prefix.name + ".*"))
    last, still, start = -1, 0.0, time.monotonic()
    while time.monotonic() - start < max_s and still < quiet_s:
        time.sleep(0.5)
        now = size()
        still = still + 0.5 if now == last else 0.0
        last = now


# ---------------------------------------------------------------- common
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
        proc.wait()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--engines", nargs="+", choices=["stage1", "flink"], default=["stage1"])
    p.add_argument("--rates", type=float, nargs="+", default=[100, 500, 1000, 2500, 5000, 10000])
    p.add_argument("--batch-timeouts", type=float, nargs="+", default=[5])
    p.add_argument("--duration", type=float, default=30, help="measured seconds per run")
    p.add_argument("--warmup", type=float, default=5, help="seconds discarded at the start")
    p.add_argument("--flink-args", default="", help='extra job.py flags, e.g. "--checkpoint-ms 600000"')
    p.add_argument("--name", default="rate_sweep", help="output file prefix in results/")
    args = p.parse_args()

    RAW.mkdir(parents=True, exist_ok=True)
    extra = shlex.split(args.flink_args)
    results = []
    for engine in args.engines:
        for batch_timeout in args.batch_timeouts:
            for rate in args.rates:
                tag = f"{args.name}_{engine}_r{rate:g}_b{batch_timeout:g}"
                log_path = RAW / f"{tag}.csv"
                for old in RAW.glob(log_path.name + "*"):  # no leftovers from an earlier run
                    old.unlink()
                group = f"bench-{tag}-{int(time.time())}"
                print(f"\n== {engine}: rate {rate:,.0f}/s, batch wait {batch_timeout:g} ms ==", flush=True)
                if engine == "stage1":
                    reader = start_consumer(log_path, batch_timeout, group)
                else:
                    ckpt_dir = RAW / f"{tag}-checkpoints"
                    reader = start_flink(log_path, batch_timeout, group, ckpt_dir, extra)
                try:
                    max_behind = run_generator(rate, args.warmup + args.duration, args.warmup)
                    if engine == "stage1":
                        time.sleep(3)  # let the consumer finish the last events
                    else:
                        wait_until_quiet(log_path)
                finally:
                    if engine == "stage1":
                        stop(reader)
                    else:
                        stop_flink(reader)
                        shutil.rmtree(ckpt_dir, ignore_errors=True)
                result = analyze(load_logs(log_path), rate, batch_timeout, args.warmup, args.duration,
                                 max_behind, engine=engine)
                results.append(result)
                print(f"   achieved {result.achieved_rate:,.0f}/s   p50={result.p50:.0f}ms  "
                      f"p95={result.p95:.0f}ms  p99={result.p99:.0f}ms  max={result.max:.0f}ms  "
                      f"generator behind={result.max_behind_s:.2f}s", flush=True)

    table = markdown_table(results)
    (RESULTS / f"latency_{args.name}.json").write_text(json.dumps([r.as_dict() for r in results], indent=2))
    (RESULTS / f"latency_{args.name}.md").write_text(table + "\n")
    title = " vs. ".join(args.engines) + f" end-to-end latency ({args.name})"
    chart(results, RESULTS / f"latency_{args.name}.png", title)
    print("\n" + table)
    print(f"\nwrote results/latency_{args.name}.json, .md and .png")


if __name__ == "__main__":
    main()
