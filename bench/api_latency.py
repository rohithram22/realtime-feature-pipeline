"""Measure how long the feature API takes to answer (serving latency).

This is a different question from end-to-end freshness: not "how old are the
features?" but "how long does a model wait for them?". Start the API first.

Run from the repo root:
    python -m bench.api_latency                       # 2,000 requests, then 10 at a time
    python -m bench.api_latency --requests 5000 --concurrency 1 10 50
"""
from __future__ import annotations

import argparse
import asyncio
import random
import time

import httpx
import numpy as np

API = "http://127.0.0.1:8000"


async def measure(n: int, concurrency: int, users: int) -> tuple[np.ndarray, float]:
    """Send n requests using `concurrency` parallel workers. Returns (latencies_ms, wall_s)."""
    latencies: list[float] = []
    rng = random.Random(0)
    ids = [rng.randrange(users) for _ in range(n)]

    async with httpx.AsyncClient(base_url=API, timeout=5) as client:
        await client.get("/health")  # open the connection before timing anything

        async def worker(chunk: list[int]) -> None:
            for user_id in chunk:
                t = time.perf_counter()
                r = await client.get(f"/features/{user_id}")
                latencies.append((time.perf_counter() - t) * 1000)
                r.raise_for_status()

        chunks = [ids[i::concurrency] for i in range(concurrency)]
        started = time.perf_counter()
        await asyncio.gather(*(worker(c) for c in chunks))
        wall = time.perf_counter() - started
    return np.array(latencies), wall


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--requests", type=int, default=2000)
    p.add_argument("--concurrency", type=int, nargs="+", default=[1, 10])
    p.add_argument("--users", type=int, default=5000)
    args = p.parse_args()

    print("| Concurrent clients | Requests/s | p50 (ms) | p95 (ms) | p99 (ms) |")
    print("|---:|---:|---:|---:|---:|")
    for c in args.concurrency:
        lat, wall = asyncio.run(measure(args.requests, c, args.users))
        p50, p95, p99 = np.percentile(lat, [50, 95, 99])
        print(f"| {c} | {args.requests / wall:,.0f} | {p50:.2f} | {p95:.2f} | {p99:.2f} |")


if __name__ == "__main__":
    main()