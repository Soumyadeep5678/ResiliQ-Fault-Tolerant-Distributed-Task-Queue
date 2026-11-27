"""The worker: pulls jobs, runs handlers, retries with backoff, dead-letters, and recovers
jobs from crashed peers.

Run with ``python -m resiliq.worker`` (or the ``resiliq-worker`` script).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import signal
import socket
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

from . import metrics
from .backoff import backoff_delay
from .breaker import OPEN, CircuitBreaker
from .broker import RedisBroker
from .config import Settings
from .errors import PermanentError
from .handlers import HandlerRegistry, JobContext
from .handlers import registry as default_registry
from .logs import configure_logging, job_id_var, worker_id_var
from .store import JobStore

logger = logging.getLogger("resiliq.worker")


def _jsonable(value: Any) -> Any:
    return json.loads(json.dumps(value, default=str))


async def wait_until_ready(fn: Callable[[], Awaitable[Any]], *, what: str,
                           attempts: int = 30, delay: float = 1.0) -> Any:
    """Retry a startup dependency (DB, Redis) until it answers. Containers start in any order."""
    for attempt in range(1, attempts + 1):
        try:
            return await fn()
        except Exception as exc:
            if attempt == attempts:
                raise
            logger.warning("waiting for dependency", extra={"dependency": what, "attempt": attempt,
                                                            "error": str(exc)})
            await asyncio.sleep(delay)
    return None


class Worker:
    def __init__(self, store: JobStore, broker: RedisBroker, *, settings: Settings,
                 registry: HandlerRegistry = default_registry, worker_id: str | None = None,
                 clock: Callable[[], float] = time.time) -> None:
        self.store = store
        self.broker = broker
        self.settings = settings
        self.registry = registry
        self.worker_id = worker_id or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        self.clock = clock
        self._breakers: dict[str, CircuitBreaker] = {}
        self._stopping = asyncio.Event()
        self._slots: list[asyncio.Task] = []
        self._background: list[asyncio.Task] = []

    # ------------------------------------------------------------------ lifecycle

    async def start(self) -> None:
        worker_id_var.set(self.worker_id)
        await self.broker.register_worker(self.worker_id, self.settings.heartbeat_ttl_seconds)
        self._background = [asyncio.create_task(self._heartbeat_loop()),
                            asyncio.create_task(self._maintenance_loop())]
        self._slots = [asyncio.create_task(self._slot_loop()) for _ in range(self.settings.worker_concurrency)]
        logger.info("worker started", extra={"concurrency": self.settings.worker_concurrency})

    def request_stop(self) -> None:
        self._stopping.set()

    async def stop(self, grace: float | None = None) -> None:
        """Graceful shutdown: stop taking jobs, let in-flight jobs finish (up to `grace` seconds)."""
        self._stopping.set()
        grace = self.settings.shutdown_grace_seconds if grace is None else grace
        if self._slots:
            _, pending = await asyncio.wait(self._slots, timeout=grace)
            for task in pending:
                task.cancel()  # unfinished jobs stay un-acked and are recovered by a peer
            await asyncio.gather(*pending, return_exceptions=True)
        for task in self._background:
            task.cancel()
        await asyncio.gather(*self._background, return_exceptions=True)
        with contextlib.suppress(Exception):
            await self.broker.release_lock(self.worker_id)
            await self.broker.deregister_worker(self.worker_id)
        logger.info("worker stopped")

    async def crash(self) -> None:
        """Test helper: die like SIGKILL -- no acks, no deregistration, no lock release."""
        for task in self._slots + self._background:
            task.cancel()
        await asyncio.gather(*self._slots, *self._background, return_exceptions=True)

    async def run(self) -> None:
        await self.start()
        await self._stopping.wait()
        await self.stop()

    # ------------------------------------------------------------------ loops

    async def _slot_loop(self) -> None:
        while not self._stopping.is_set():
            try:
                job_id = await self.broker.reserve(self.worker_id, self.settings.reserve_timeout_seconds)
            except Exception:
                logger.exception("could not reserve a job; retrying")
                await asyncio.sleep(1.0)
                continue
            if job_id is None:
                # Redis already waited `reserve_timeout_seconds`; this short pause only guards
                # against a backend that returns immediately and would otherwise busy-spin.
                await asyncio.sleep(0.01)
                continue
            try:
                await self.process(job_id)
            except Exception:
                logger.exception("unexpected error while processing; returning job to the queue",
                                 extra={"job_id": job_id})
                with contextlib.suppress(Exception):
                    await self.broker.requeue(self.worker_id, job_id)
                await asyncio.sleep(1.0)

    async def _heartbeat_loop(self) -> None:
        while True:
            try:
                await self.broker.heartbeat(self.worker_id, self.settings.heartbeat_ttl_seconds)
            except Exception:
                logger.exception("heartbeat failed")
            await asyncio.sleep(self.settings.heartbeat_interval_seconds)

    async def _maintenance_loop(self) -> None:
        interval = self.settings.maintenance_interval_seconds
        while True:
            try:
                if await self.broker.try_lock(self.worker_id, ttl=interval * 5):
                    await self.maintenance_once()
            except Exception:
                logger.exception("maintenance pass failed")
            await asyncio.sleep(interval)

    # ------------------------------------------------------------------ recovery

    async def maintenance_once(self) -> dict[str, int]:
        """One recovery pass. Only the worker holding the maintenance lock runs it."""
        now = self.clock()
        promoted = await self.broker.promote_due(now)

        # 1. Workers whose heartbeat expired: put their in-flight jobs back on the queue, and end
        #    their PostgreSQL leases now rather than waiting for them to run out.
        dead_workers = await self.broker.recover_dead_workers()
        recovered = [job_id for job_ids in dead_workers.values() for job_id in job_ids]
        if dead_workers:
            await self.store.expire_leases_of(list(dead_workers), now)

        # 2. Jobs whose lease expired in PostgreSQL: requeue them, or dead-letter if out of attempts.
        requeued, dead = await self.store.recover_expired_leases(now)
        for job_id in requeued:
            await self.broker.enqueue(job_id)
        for job_id in dead:
            await self.broker.push_dlq(job_id)

        # 3. Jobs that PostgreSQL says are queued but Redis lost (e.g. the API died between
        #    COMMIT and LPUSH, or Redis restarted without persistence). Only safe to judge when
        #    the ready queue is empty; duplicates are harmless because claims are conditional.
        orphans = 0
        if await self.broker.ready_depth() == 0:
            cutoff = now - self.settings.stale_queued_seconds
            for job_id in await self.store.orphan_candidates(cutoff):
                if not await self.broker.is_delayed(job_id):
                    await self.broker.enqueue(job_id)
                    orphans += 1

        if recovered:
            metrics.JOBS_RECOVERED.labels("dead_worker").inc(len(recovered))
        if requeued or dead:
            metrics.JOBS_RECOVERED.labels("lease_expired").inc(len(requeued) + len(dead))
        if orphans:
            metrics.JOBS_RECOVERED.labels("orphaned").inc(orphans)
        if recovered or requeued or dead or orphans:
            logger.warning("recovered jobs", extra={"from_dead_workers": len(recovered),
                                                    "lease_expired_requeued": len(requeued),
                                                    "lease_expired_dead": len(dead), "orphaned": orphans})
        return {"promoted": promoted, "recovered": len(recovered), "requeued": len(requeued),
                "dead": len(dead), "orphans": orphans}

    # ------------------------------------------------------------------ job execution

    def breaker(self, job_type: str) -> CircuitBreaker:
        if job_type not in self._breakers:
            self._breakers[job_type] = CircuitBreaker(self.settings.breaker_failure_threshold,
                                                      self.settings.breaker_reset_seconds)
        return self._breakers[job_type]

    async def process(self, job_id: str) -> str:
        """Handle one delivery. Returns the outcome: succeeded, retry, dead, deferred, skipped or stale."""
        job = await self.store.claim(job_id, self.worker_id, self.settings.lease_seconds)
        if job is None:
            # Already running elsewhere, finished, cancelled or not yet due: a duplicate delivery.
            await self.broker.ack(self.worker_id, job_id)
            metrics.DUPLICATE_DELIVERIES.inc()
            logger.info("dropped duplicate delivery", extra={"job_id": job_id})
            return "skipped"
        token = job_id_var.set(job_id)
        try:
            return await self._execute(job)
        finally:
            job_id_var.reset(token)

    async def _execute(self, job: dict[str, Any]) -> str:
        job_type = job["type"]
        attempt = job["attempts"]
        started = self.clock()
        metrics.JOBS_STARTED.labels(job_type).inc()
        metrics.WORKER_LAG.observe(max(0.0, started - job["run_at"]))

        breaker = self.breaker(job_type)
        if not breaker.allow():
            run_at = started + max(0.1, breaker.retry_after())
            if await self.store.defer(job["id"], attempt, run_at, "circuit breaker open",
                                      worker_id=self.worker_id):
                await self.broker.schedule(job["id"], run_at)
            await self.broker.ack(self.worker_id, job["id"])
            metrics.JOBS_DEFERRED.labels(job_type).inc()
            return "deferred"

        if job_type not in self.registry:
            return await self._dead(job, f"no handler registered for job type '{job_type}'", started)

        ctx = JobContext(job_id=job["id"], job_type=job_type, attempt=attempt,
                         max_attempts=job["max_attempts"], worker_id=self.worker_id, store=self.store)
        try:
            result = await asyncio.wait_for(self.registry.get(job_type)(job["payload"], ctx),
                                            timeout=self.settings.job_timeout_seconds)
        except PermanentError as exc:
            breaker.record_success()  # the dependency answered; the input was bad
            self._update_breaker_gauge(job_type, breaker)
            return await self._dead(job, self._describe(exc), started)
        except Exception as exc:  # RetryableError, timeouts, and unexpected bugs are all retried
            breaker.record_failure()
            self._update_breaker_gauge(job_type, breaker)
            return await self._retry_or_dead(job, exc, started)

        breaker.record_success()
        self._update_breaker_gauge(job_type, breaker)
        if await self.store.complete(job["id"], attempt, _jsonable(result), worker_id=self.worker_id):
            outcome = "succeeded"
            metrics.JOBS_SUCCEEDED.labels(job_type).inc()
            logger.info("job succeeded", extra={"attempt": attempt,
                                                "duration_ms": round((self.clock() - started) * 1000, 1)})
        else:
            outcome = "stale"  # our lease expired and another worker owns the job now
            logger.warning("result discarded: lease was lost", extra={"attempt": attempt})
        metrics.JOB_DURATION.labels(job_type, outcome).observe(self.clock() - started)
        await self.broker.ack(self.worker_id, job["id"])
        return outcome

    async def _retry_or_dead(self, job: dict[str, Any], exc: BaseException, started: float) -> str:
        error = self._describe(exc)
        if job["attempts"] >= job["max_attempts"]:
            return await self._dead(job, f"{error} (gave up after {job['attempts']} attempts)", started)
        delay = backoff_delay(job["attempts"], self.settings.backoff_base_seconds,
                              self.settings.backoff_cap_seconds)
        run_at = self.clock() + delay
        if await self.store.retry_later(job["id"], job["attempts"], error, run_at, worker_id=self.worker_id):
            await self.broker.schedule(job["id"], run_at)
            metrics.JOB_RETRIES.labels(job["type"]).inc()
            logger.warning("job failed; retry scheduled",
                           extra={"attempt": job["attempts"], "delay_s": round(delay, 3), "error": error})
        metrics.JOB_DURATION.labels(job["type"], "retry").observe(self.clock() - started)
        await self.broker.ack(self.worker_id, job["id"])
        return "retry"

    async def _dead(self, job: dict[str, Any], error: str, started: float) -> str:
        if await self.store.mark_dead(job["id"], job["attempts"], error, worker_id=self.worker_id):
            await self.broker.push_dlq(job["id"])
            metrics.JOBS_DEAD.labels(job["type"]).inc()
            logger.error("job moved to dead-letter queue", extra={"attempt": job["attempts"], "error": error})
        metrics.JOB_DURATION.labels(job["type"], "dead").observe(self.clock() - started)
        await self.broker.ack(self.worker_id, job["id"])
        return "dead"

    def _describe(self, exc: BaseException) -> str:
        if isinstance(exc, TimeoutError):
            return f"TimeoutError: handler exceeded {self.settings.job_timeout_seconds}s"
        return f"{type(exc).__name__}: {exc}"

    @staticmethod
    def _update_breaker_gauge(job_type: str, breaker: CircuitBreaker) -> None:
        metrics.CIRCUIT_OPEN.labels(job_type).set(1 if breaker.state == OPEN else 0)


# ---------------------------------------------------------------------- entry point

async def _main(settings: Settings) -> None:
    from prometheus_client import start_http_server

    start_http_server(settings.worker_metrics_port)
    store = JobStore.from_url(settings.database_url)
    broker = RedisBroker.from_url(settings.redis_url, settings.queue_prefix)
    try:
        await wait_until_ready(store.init_schema, what="postgresql")
        await wait_until_ready(broker.ping, what="redis")
        worker = Worker(store, broker, settings=settings)
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, worker.request_stop)
        await worker.run()
    finally:
        await broker.close()
        await store.close()


def main() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    asyncio.run(_main(settings))


if __name__ == "__main__":
    main()
