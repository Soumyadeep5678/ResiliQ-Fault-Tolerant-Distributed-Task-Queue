"""Redis broker: moves job ids between queues using the reliable-queue pattern.

Keys (with the default prefix "resiliq"):

  resiliq:ready              LIST  job ids ready to run (LPUSH in, consumed from the right: FIFO)
  resiliq:delayed            ZSET  job ids waiting for a retry/backoff time (score = run_at)
  resiliq:processing:<w>     LIST  job ids worker <w> has taken but not yet acknowledged
  resiliq:heartbeat:<w>      STR   exists while worker <w> is alive (expires after a TTL)
  resiliq:workers            SET   every worker that has registered
  resiliq:dlq                LIST  dead-lettered job ids (an index; PostgreSQL holds the details)
  resiliq:lock:maintenance   STR   lease that elects one worker to run recovery

A worker takes a job with BLMOVE ready -> processing:<w>, which is atomic: the id is never
"in flight" outside Redis. If the worker dies, its processing list is still there, and the
maintenance loop moves it back to the ready queue once the heartbeat expires.
"""

from __future__ import annotations

import time

import redis.asyncio as aioredis


class RedisBroker:
    def __init__(self, client: aioredis.Redis, prefix: str = "resiliq") -> None:
        self.r = client
        self.prefix = prefix
        self.ready = f"{prefix}:ready"
        self.delayed = f"{prefix}:delayed"
        self.dlq = f"{prefix}:dlq"
        self.workers = f"{prefix}:workers"
        self.lock_key = f"{prefix}:lock:maintenance"

    @classmethod
    def from_url(cls, url: str, prefix: str = "resiliq") -> RedisBroker:
        return cls(aioredis.from_url(url, decode_responses=True, health_check_interval=30), prefix)

    def processing(self, worker_id: str) -> str:
        return f"{self.prefix}:processing:{worker_id}"

    def heartbeat_key(self, worker_id: str) -> str:
        return f"{self.prefix}:heartbeat:{worker_id}"

    async def close(self) -> None:
        await self.r.aclose()

    async def ping(self) -> bool:
        return bool(await self.r.ping())

    # ------------------------------------------------------------------ producing

    async def enqueue(self, job_id: str) -> None:
        await self.r.lpush(self.ready, job_id)

    async def schedule(self, job_id: str, run_at: float) -> None:
        await self.r.zadd(self.delayed, {job_id: run_at})

    async def promote_due(self, now: float | None = None, limit: int = 1000) -> int:
        """Move delayed jobs whose time has come onto the ready queue."""
        now = time.time() if now is None else now
        due = await self.r.zrangebyscore(self.delayed, "-inf", now, start=0, num=limit)
        moved = 0
        for job_id in due:
            # Only the caller that actually removed the entry pushes it, so a job is promoted once.
            if await self.r.zrem(self.delayed, job_id):
                await self.r.rpush(self.ready, job_id)  # due jobs jump to the front of the line
                moved += 1
        return moved

    async def is_delayed(self, job_id: str) -> bool:
        return await self.r.zscore(self.delayed, job_id) is not None

    # ------------------------------------------------------------------ consuming

    async def reserve(self, worker_id: str, timeout: float = 1.0) -> str | None:
        """Atomically move the oldest ready job into this worker's processing list."""
        return await self.r.blmove(self.ready, self.processing(worker_id), timeout, "RIGHT", "LEFT")

    async def ack(self, worker_id: str, job_id: str) -> None:
        await self.r.lrem(self.processing(worker_id), 1, job_id)

    async def requeue(self, worker_id: str, job_id: str) -> None:
        """Give a reserved job back (e.g. the database was unreachable)."""
        async with self.r.pipeline(transaction=True) as pipe:
            pipe.lrem(self.processing(worker_id), 1, job_id)
            pipe.rpush(self.ready, job_id)
            await pipe.execute()

    # ------------------------------------------------------------------ liveness

    async def register_worker(self, worker_id: str, ttl: float) -> None:
        await self.r.sadd(self.workers, worker_id)
        await self.heartbeat(worker_id, ttl)

    async def heartbeat(self, worker_id: str, ttl: float) -> None:
        await self.r.set(self.heartbeat_key(worker_id), str(time.time()), px=max(1, int(ttl * 1000)))

    async def deregister_worker(self, worker_id: str) -> None:
        # If jobs are still in the processing list (forced shutdown), stay registered without a
        # heartbeat, so the next maintenance pass returns those jobs to the queue.
        if await self.r.llen(self.processing(worker_id)) == 0:
            await self.r.srem(self.workers, worker_id)
        await self.r.delete(self.heartbeat_key(worker_id))

    async def recover_dead_workers(self) -> dict[str, list[str]]:
        """Return the in-flight jobs of every worker whose heartbeat has expired to the queue.

        Returns {dead_worker_id: [recovered job ids]}.
        """
        recovered: dict[str, list[str]] = {}
        for worker_id in await self.r.smembers(self.workers):
            if await self.r.exists(self.heartbeat_key(worker_id)):
                continue
            jobs = recovered.setdefault(worker_id, [])
            while (job_id := await self.r.lmove(self.processing(worker_id), self.ready, "RIGHT", "RIGHT")):
                jobs.append(job_id)
            await self.r.srem(self.workers, worker_id)
        return recovered

    # ------------------------------------------------------------------ leader election

    async def try_lock(self, owner: str, ttl: float) -> bool:
        ms = max(1, int(ttl * 1000))
        if await self.r.set(self.lock_key, owner, nx=True, px=ms):
            return True
        if await self.r.get(self.lock_key) == owner:
            await self.r.pexpire(self.lock_key, ms)
            return True
        return False

    async def release_lock(self, owner: str) -> None:
        if await self.r.get(self.lock_key) == owner:
            await self.r.delete(self.lock_key)

    # ------------------------------------------------------------------ dead-letter index

    async def push_dlq(self, job_id: str) -> None:
        await self.r.lpush(self.dlq, job_id)

    async def remove_dlq(self, job_id: str) -> None:
        await self.r.lrem(self.dlq, 0, job_id)

    # ------------------------------------------------------------------ introspection

    async def ready_depth(self) -> int:
        return int(await self.r.llen(self.ready))

    async def depths(self) -> dict[str, int]:
        processing = 0
        alive = 0
        for worker_id in await self.r.smembers(self.workers):
            processing += int(await self.r.llen(self.processing(worker_id)))
            alive += int(await self.r.exists(self.heartbeat_key(worker_id)))
        return {
            "ready": int(await self.r.llen(self.ready)),
            "delayed": int(await self.r.zcard(self.delayed)),
            "processing": processing,
            "dlq": int(await self.r.llen(self.dlq)),
            "workers_alive": alive,
        }
