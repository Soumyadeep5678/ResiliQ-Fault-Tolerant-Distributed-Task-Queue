"""PostgreSQL job store: the source of truth for every job's state.

Redis only carries job ids. Every state change happens here, through a conditional UPDATE,
so a stale or duplicate delivery can never overwrite newer state:

* ``claim``   moves queued/retrying -> running and bumps ``attempts``. The new attempt
              number is the job's *fencing token*.
* ``complete`` / ``retry_later`` / ``mark_dead`` / ``defer`` only apply while the job is
              still running under the same fencing token. A worker that lost its lease
              (it was presumed dead and the job was handed to someone else) cannot clobber
              the new owner's result.
"""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from collections.abc import Callable
from typing import Any

from sqlalchemy import case, event, func, insert, null, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from .db import CLAIMABLE, JobStatus, job_events, jobs, metadata, side_effects

# Tolerate small clock differences between the machine that scheduled a job and the worker.
CLOCK_SKEW_SECONDS = 1.0


class IdempotencyConflict(Exception):
    """The idempotency key was already used for a different request."""

    def __init__(self, job_id: str) -> None:
        super().__init__(f"Idempotency-Key was already used for job {job_id} with a different request body")
        self.job_id = job_id


def request_fingerprint(job_type: str, payload: dict[str, Any], max_attempts: int) -> str:
    raw = json.dumps({"type": job_type, "payload": payload, "max_attempts": max_attempts},
                     sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode()).hexdigest()


def _serialize_sqlite_transactions(engine: AsyncEngine) -> None:
    """SQLite (tests only): take the write lock at BEGIN so concurrent writers queue up
    behind busy_timeout instead of failing with 'database is locked'."""

    @event.listens_for(engine.sync_engine, "connect")
    def _on_connect(dbapi_connection, _record):  # pragma: no cover - driver hook
        dbapi_connection.isolation_level = None
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA busy_timeout=30000")
        cursor.close()

    @event.listens_for(engine.sync_engine, "begin")
    def _on_begin(connection):  # pragma: no cover - driver hook
        connection.exec_driver_sql("BEGIN IMMEDIATE")


class JobStore:
    def __init__(self, engine: AsyncEngine, clock: Callable[[], float] = time.time) -> None:
        self.engine = engine
        self.clock = clock

    @classmethod
    def from_url(cls, url: str, clock: Callable[[], float] = time.time) -> JobStore:
        if url.startswith("sqlite"):
            engine = create_async_engine(url, poolclass=NullPool, connect_args={"timeout": 30})
            _serialize_sqlite_transactions(engine)
        else:
            engine = create_async_engine(url, pool_size=10, max_overflow=20, pool_pre_ping=True)
        return cls(engine, clock)

    # ------------------------------------------------------------------ lifecycle

    async def init_schema(self) -> None:
        async with self.engine.begin() as conn:
            await conn.run_sync(metadata.create_all)

    async def drop_schema(self) -> None:
        async with self.engine.begin() as conn:
            await conn.run_sync(metadata.drop_all)

    async def close(self) -> None:
        await self.engine.dispose()

    async def ping(self) -> bool:
        async with self.engine.connect() as conn:
            await conn.execute(select(1))
        return True

    # ------------------------------------------------------------------ helpers

    @staticmethod
    async def _event(conn: AsyncConnection, job_id: str, name: str, attempt: int,
                     worker_id: str | None, detail: str | None, at: float) -> None:
        await conn.execute(insert(job_events).values(
            job_id=job_id, at=at, event=name, attempt=attempt, worker_id=worker_id, detail=detail))

    async def _fetch_one(self, stmt) -> dict[str, Any] | None:
        async with self.engine.connect() as conn:
            row = (await conn.execute(stmt)).mappings().first()
        return dict(row) if row else None

    async def _finish(self, job_id: str, fence: int, values: dict[str, Any], event_name: str,
                      detail: str | None = None, worker_id: str | None = None) -> bool:
        """Apply a transition to a running job, only if it still holds fencing token `fence`."""
        now = self.clock()
        stmt = (update(jobs)
                .where(jobs.c.id == job_id, jobs.c.status == JobStatus.RUNNING.value, jobs.c.attempts == fence)
                .values(**values, lease_until=None, updated_at=now))
        async with self.engine.begin() as conn:
            result = await conn.execute(stmt)
            if result.rowcount != 1:
                return False
            await self._event(conn, job_id, event_name, fence, worker_id, detail, now)
        return True

    # ------------------------------------------------------------------ create & read

    async def create(self, job_type: str, payload: dict[str, Any], *, max_attempts: int,
                     idempotency_key: str | None = None, delay_seconds: float = 0.0,
                     ) -> tuple[dict[str, Any], bool]:
        """Insert a job. Returns (job, created). A repeated idempotency key with the same request
        returns the original job with created=False; with a different request it raises
        IdempotencyConflict."""
        now = self.clock()
        fingerprint = request_fingerprint(job_type, payload, max_attempts)
        row: dict[str, Any] = {
            "id": str(uuid.uuid4()), "type": job_type, "payload": payload,
            "status": JobStatus.QUEUED.value, "attempts": 0, "max_attempts": max_attempts,
            "idempotency_key": idempotency_key, "request_hash": fingerprint,
            "result": None, "last_error": None, "worker_id": None,
            "run_at": now + max(0.0, delay_seconds), "lease_until": None,
            "created_at": now, "updated_at": now, "started_at": None, "finished_at": None,
        }
        try:
            async with self.engine.begin() as conn:
                await conn.execute(insert(jobs).values(**row))
                await self._event(conn, row["id"], "created", 0, None, None, now)
        except IntegrityError:
            if idempotency_key is None:
                raise
            existing = await self.get_by_idempotency_key(idempotency_key)
            if existing is None:
                raise
            if existing["request_hash"] != fingerprint:
                raise IdempotencyConflict(existing["id"]) from None
            return existing, False
        return row, True

    async def get(self, job_id: str) -> dict[str, Any] | None:
        return await self._fetch_one(select(jobs).where(jobs.c.id == job_id))

    async def get_by_idempotency_key(self, key: str) -> dict[str, Any] | None:
        return await self._fetch_one(select(jobs).where(jobs.c.idempotency_key == key))

    async def list(self, *, status: str | None = None, job_type: str | None = None,
                   limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        stmt = select(jobs).order_by(jobs.c.created_at.desc(), jobs.c.id).limit(limit).offset(offset)
        if status is not None:
            stmt = stmt.where(jobs.c.status == status)
        if job_type is not None:
            stmt = stmt.where(jobs.c.type == job_type)
        async with self.engine.connect() as conn:
            rows = (await conn.execute(stmt)).mappings().all()
        return [dict(r) for r in rows]

    async def events(self, job_id: str) -> list[dict[str, Any]]:
        stmt = select(job_events).where(job_events.c.job_id == job_id).order_by(job_events.c.id)
        async with self.engine.connect() as conn:
            rows = (await conn.execute(stmt)).mappings().all()
        return [dict(r) for r in rows]

    async def counts_by_status(self) -> dict[str, int]:
        stmt = select(jobs.c.status, func.count()).group_by(jobs.c.status)
        async with self.engine.connect() as conn:
            rows = (await conn.execute(stmt)).all()
        counts = {status.value: 0 for status in JobStatus}
        counts.update({status: count for status, count in rows})
        return counts

    # ------------------------------------------------------------------ worker transitions

    async def claim(self, job_id: str, worker_id: str, lease_seconds: float) -> dict[str, Any] | None:
        """Lease a job to a worker. Returns None if the job is not claimable (already running,
        finished, cancelled, not yet due) -- i.e. this delivery is a duplicate and must be dropped."""
        now = self.clock()
        stmt = (update(jobs)
                .where(jobs.c.id == job_id, jobs.c.status.in_(CLAIMABLE),
                       jobs.c.run_at <= now + CLOCK_SKEW_SECONDS)
                .values(status=JobStatus.RUNNING.value, attempts=jobs.c.attempts + 1, worker_id=worker_id,
                        lease_until=now + lease_seconds, updated_at=now,
                        started_at=func.coalesce(jobs.c.started_at, now))
                .returning(*jobs.c))
        async with self.engine.begin() as conn:
            row = (await conn.execute(stmt)).mappings().first()
            if row is None:
                return None
            job = dict(row)
            await self._event(conn, job_id, "started", job["attempts"], worker_id, None, now)
        return job

    async def complete(self, job_id: str, fence: int, result: Any, worker_id: str | None = None) -> bool:
        return await self._finish(job_id, fence, {
            "status": JobStatus.SUCCEEDED.value, "result": result, "finished_at": self.clock(),
        }, "succeeded", worker_id=worker_id)

    async def retry_later(self, job_id: str, fence: int, error: str, run_at: float,
                          worker_id: str | None = None) -> bool:
        return await self._finish(job_id, fence, {
            "status": JobStatus.RETRYING.value, "run_at": run_at, "last_error": error, "worker_id": None,
        }, "retry_scheduled", detail=error, worker_id=worker_id)

    async def mark_dead(self, job_id: str, fence: int, error: str, worker_id: str | None = None) -> bool:
        return await self._finish(job_id, fence, {
            "status": JobStatus.DEAD.value, "last_error": error, "finished_at": self.clock(),
        }, "dead", detail=error, worker_id=worker_id)

    async def defer(self, job_id: str, fence: int, run_at: float, reason: str,
                    worker_id: str | None = None) -> bool:
        """Push a job back without consuming an attempt (used while a circuit breaker is open)."""
        return await self._finish(job_id, fence, {
            "status": JobStatus.RETRYING.value, "run_at": run_at, "worker_id": None,
            "attempts": jobs.c.attempts - 1,
        }, "deferred", detail=reason, worker_id=worker_id)

    # ------------------------------------------------------------------ operator actions

    async def cancel(self, job_id: str) -> dict[str, Any] | None:
        now = self.clock()
        stmt = (update(jobs).where(jobs.c.id == job_id, jobs.c.status.in_(CLAIMABLE))
                .values(status=JobStatus.CANCELLED.value, finished_at=now, updated_at=now)
                .returning(*jobs.c))
        async with self.engine.begin() as conn:
            row = (await conn.execute(stmt)).mappings().first()
            if row is None:
                return None
            await self._event(conn, job_id, "cancelled", row["attempts"], None, None, now)
        return dict(row)

    async def replay(self, job_id: str) -> dict[str, Any] | None:
        """Move a dead-lettered job back to the queue with a fresh attempt budget."""
        now = self.clock()
        stmt = (update(jobs).where(jobs.c.id == job_id, jobs.c.status == JobStatus.DEAD.value)
                .values(status=JobStatus.QUEUED.value, attempts=0, run_at=now, finished_at=None,
                        result=None, updated_at=now)
                .returning(*jobs.c))
        async with self.engine.begin() as conn:
            row = (await conn.execute(stmt)).mappings().first()
            if row is None:
                return None
            await self._event(conn, job_id, "replayed", 0, None, None, now)
        return dict(row)

    # ------------------------------------------------------------------ recovery

    async def recover_expired_leases(self, now: float | None = None) -> tuple[list[str], list[str]]:
        """Jobs whose worker stopped renewing (crashed, partitioned) go back to the queue, or to
        the DLQ if they have used every attempt. Returns (requeued_ids, dead_ids)."""
        now = self.clock() if now is None else now
        exhausted = jobs.c.attempts >= jobs.c.max_attempts
        stmt = (update(jobs)
                .where(jobs.c.status == JobStatus.RUNNING.value, jobs.c.lease_until < now)
                .values(status=case((exhausted, JobStatus.DEAD.value), else_=JobStatus.QUEUED.value),
                        finished_at=case((exhausted, now), else_=null()),
                        run_at=now, lease_until=None, worker_id=None, updated_at=now,
                        last_error="lease expired: the worker stopped responding")
                .returning(jobs.c.id, jobs.c.status, jobs.c.attempts))
        requeued: list[str] = []
        dead: list[str] = []
        async with self.engine.begin() as conn:
            rows = (await conn.execute(stmt)).all()
            for job_id, status, attempts in rows:
                (dead if status == JobStatus.DEAD.value else requeued).append(job_id)
                await self._event(conn, job_id, "lease_expired", attempts, None, status, now)
        return requeued, dead

    async def expire_leases_of(self, worker_ids: list[str], now: float | None = None) -> int:
        """End the leases of workers known to be dead (heartbeat expired), so their jobs are
        requeued now instead of when the lease would have run out. Safe even if a worker was
        only slow: its fencing token no longer matches once the job is re-claimed."""
        if not worker_ids:
            return 0
        now = self.clock() if now is None else now
        stmt = (update(jobs)
                .where(jobs.c.status == JobStatus.RUNNING.value, jobs.c.worker_id.in_(worker_ids),
                       jobs.c.lease_until >= now)
                .values(lease_until=now - 0.001))
        async with self.engine.begin() as conn:
            return (await conn.execute(stmt)).rowcount

    async def orphan_candidates(self, cutoff: float, limit: int = 500) -> list[str]:
        """Claimable jobs that have been due since before `cutoff`. If the ready queue is empty,
        these were lost on the Redis side (e.g. the API crashed between commit and push)."""
        stmt = (select(jobs.c.id).where(jobs.c.status.in_(CLAIMABLE), jobs.c.run_at <= cutoff)
                .order_by(jobs.c.run_at).limit(limit))
        async with self.engine.connect() as conn:
            return list((await conn.execute(stmt)).scalars().all())

    # ------------------------------------------------------------------ idempotent side effects

    async def get_effect(self, key: str) -> dict[str, Any] | None:
        return await self._fetch_one(select(side_effects).where(side_effects.c.key == key))

    async def record_effect(self, key: str, job_id: str, result: Any) -> bool:
        """Returns False if an effect with this key was already recorded."""
        try:
            async with self.engine.begin() as conn:
                await conn.execute(insert(side_effects).values(
                    key=key, job_id=job_id, result=result, created_at=self.clock()))
        except IntegrityError:
            return False
        return True

    async def effects_count(self) -> int:
        async with self.engine.connect() as conn:
            return int((await conn.execute(select(func.count()).select_from(side_effects))).scalar_one())
