#!/usr/bin/env python3
"""Chaos test: SIGKILL worker containers while jobs are in flight, then prove nothing was lost.

Each job is a `send_email` with a simulated side effect. At the end the script checks that:
  * every submitted job reached `succeeded` (none lost, none stuck),
  * exactly one side effect was recorded per job (no duplicate emails).

    docker compose up -d --build
    python scripts/chaos.py --jobs 2000 --kills 6
"""

from __future__ import annotations

import argparse
import asyncio
import random
import subprocess
import sys
import time
import uuid
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
TERMINAL = {"succeeded", "dead", "cancelled"}


def docker(*args: str) -> str:
    return subprocess.run(["docker", *args], cwd=ROOT, check=True, capture_output=True, text=True).stdout.strip()


async def chaos_monkey(service: str, kills: int, interval: float, downtime: float, log: list[str]) -> None:
    rng = random.Random()
    for n in range(1, kills + 1):
        await asyncio.sleep(interval)
        containers = docker("compose", "ps", "-q", service).split()
        if not containers:
            continue
        victim = rng.choice(containers)
        await asyncio.to_thread(docker, "kill", "--signal", "KILL", victim)
        log.append(f"kill #{n}: SIGKILL {victim[:12]} at t={time.perf_counter():.1f}")
        print(log[-1])
        await asyncio.sleep(downtime)
        await asyncio.to_thread(docker, "start", victim)


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--jobs", type=int, default=2000)
    parser.add_argument("--latency", type=float, default=0.2, help="simulated work per job (seconds)")
    parser.add_argument("--kills", type=int, default=6)
    parser.add_argument("--interval", type=float, default=4.0, help="seconds between kills")
    parser.add_argument("--downtime", type=float, default=2.0, help="seconds a killed worker stays down")
    parser.add_argument("--service", default="worker")
    parser.add_argument("--timeout", type=float, default=900)
    args = parser.parse_args()

    run_id = uuid.uuid4().hex[:8]
    async with httpx.AsyncClient(base_url=args.url, timeout=30) as client:
        baseline_effects = (await client.get("/v1/stats")).json()["side_effects"]
        sem = asyncio.Semaphore(50)

        async def submit(i: int) -> str:
            async with sem:
                r = await client.post("/v1/jobs", headers={"Idempotency-Key": f"chaos-{run_id}-{i}"}, json={
                    "type": "send_email", "max_attempts": 10,
                    "payload": {"to": f"user{i}@example.com", "latency": args.latency}})
                r.raise_for_status()
                return r.json()["id"]

        t0 = time.perf_counter()
        print(f"submitting {args.jobs} jobs; killing a '{args.service}' container every {args.interval}s "
              f"({args.kills} kills)")
        kill_log: list[str] = []
        monkey = asyncio.create_task(chaos_monkey(args.service, args.kills, args.interval, args.downtime, kill_log))
        ids = await asyncio.gather(*(submit(i) for i in range(args.jobs)))

        pending = set(ids)
        jobs: dict[str, dict] = {}

        async def fetch(job_id: str) -> None:
            async with sem:
                job = (await client.get(f"/v1/jobs/{job_id}")).json()
            if job["status"] in TERMINAL:
                jobs[job_id] = job
                pending.discard(job_id)

        while pending and time.perf_counter() - t0 < args.timeout:
            await asyncio.sleep(1.0)
            await asyncio.gather(*(fetch(j) for j in list(pending)))
            print(f"  {args.jobs - len(pending)}/{args.jobs} finished", end="\r")
        await monkey
        elapsed = time.perf_counter() - t0
        effects = (await client.get("/v1/stats")).json()["side_effects"] - baseline_effects

    succeeded = sum(1 for j in jobs.values() if j["status"] == "succeeded")
    dead = sum(1 for j in jobs.values() if j["status"] == "dead")
    retried = sum(1 for j in jobs.values() if j["attempts"] > 1)
    deduplicated = sum(1 for j in jobs.values() if (j.get("result") or {}).get("deduplicated"))

    print("\n")
    print(f"workers killed            {len(kill_log)} (SIGKILL, mid-run)")
    print(f"jobs submitted            {args.jobs}")
    print(f"succeeded                 {succeeded}")
    print(f"dead-lettered             {dead}")
    print(f"LOST (never finished)     {len(pending)}")
    print(f"recovered & re-run        {retried} jobs needed more than one attempt")
    print(f"duplicate emails blocked  {deduplicated}")
    print(f"side effects recorded     {effects} (expected {args.jobs})")
    print(f"elapsed                   {elapsed:.1f} s")
    ok = succeeded == args.jobs and not pending and effects == args.jobs
    print("\nRESULT: " + ("PASS - zero lost jobs, exactly-once side effects" if ok else "FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
