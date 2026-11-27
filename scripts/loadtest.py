#!/usr/bin/env python3
"""Throughput test: submit jobs over HTTP and time how long the workers take to finish them.

    docker compose up -d --build
    python scripts/loadtest.py --jobs 5000 --type sleep --seconds 0.05
"""

from __future__ import annotations

import argparse
import asyncio
import statistics
import sys
import time
import uuid

import httpx


def percentile(values: list[float], pct: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * pct))]


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--jobs", type=int, default=5000)
    parser.add_argument("--concurrency", type=int, default=50, help="parallel HTTP submissions")
    parser.add_argument("--type", default="sleep", choices=["sleep", "echo", "send_email", "hash"])
    parser.add_argument("--seconds", type=float, default=0.05, help="work per job for --type sleep")
    parser.add_argument("--timeout", type=float, default=600)
    args = parser.parse_args()

    payload = {"sleep": {"seconds": args.seconds}, "echo": {"n": 1},
               "send_email": {"to": "load@example.com", "latency": args.seconds},
               "hash": {"data": "resiliq", "rounds": 2000}}[args.type]
    run_id = uuid.uuid4().hex[:8]
    latencies: list[float] = []

    async with httpx.AsyncClient(base_url=args.url, timeout=30) as client:
        stats = (await client.get("/v1/stats")).json()
        baseline = stats["jobs"]["succeeded"]
        print(f"workers alive: {stats['workers_alive']}  |  submitting {args.jobs} '{args.type}' jobs ...")

        sem = asyncio.Semaphore(args.concurrency)

        async def submit(i: int) -> None:
            async with sem:
                started = time.perf_counter()
                response = await client.post("/v1/jobs", json={"type": args.type, "payload": payload},
                                             headers={"Idempotency-Key": f"load-{run_id}-{i}"})
                response.raise_for_status()
                latencies.append(time.perf_counter() - started)

        t0 = time.perf_counter()
        await asyncio.gather(*(submit(i) for i in range(args.jobs)))
        submitted = time.perf_counter()

        done = 0
        while done < args.jobs:
            if time.perf_counter() - t0 > args.timeout:
                print(f"timed out with {done}/{args.jobs} done", file=sys.stderr)
                return 1
            await asyncio.sleep(0.2)
            done = (await client.get("/v1/stats")).json()["jobs"]["succeeded"] - baseline
        finished = time.perf_counter()
        final = (await client.get("/v1/stats")).json()

    elapsed = finished - t0
    print()
    print(f"jobs                 {args.jobs}")
    print(f"submit rate          {args.jobs / (submitted - t0):,.0f} jobs/s")
    print(f"submit latency       p50 {percentile(latencies, .50) * 1000:.1f} ms | "
          f"p95 {percentile(latencies, .95) * 1000:.1f} ms | p99 {percentile(latencies, .99) * 1000:.1f} ms | "
          f"mean {statistics.mean(latencies) * 1000:.1f} ms")
    print(f"end-to-end time      {elapsed:.1f} s (first submit -> last completion)")
    print(f"throughput           {args.jobs / elapsed * 60:,.0f} jobs/min "
          f"({args.jobs / elapsed:,.0f} jobs/s) across {final['workers_alive']} workers")
    print(f"dead-lettered        {final['jobs']['dead']}")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
