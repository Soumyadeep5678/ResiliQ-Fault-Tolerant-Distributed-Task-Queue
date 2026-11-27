"""PostgreSQL schema (also runs on SQLite, which the unit tests use)."""

from __future__ import annotations

from enum import StrEnum

from sqlalchemy import JSON, Column, Float, Index, Integer, MetaData, String, Table, Text
from sqlalchemy.dialects.postgresql import JSONB

JsonType = JSON().with_variant(JSONB(), "postgresql")


class JobStatus(StrEnum):
    QUEUED = "queued"        # waiting in the ready queue
    RUNNING = "running"      # leased by a worker
    RETRYING = "retrying"    # failed, waiting for its backoff delay to pass
    SUCCEEDED = "succeeded"
    DEAD = "dead"            # in the dead-letter queue
    CANCELLED = "cancelled"


CLAIMABLE = (JobStatus.QUEUED.value, JobStatus.RETRYING.value)
TERMINAL = (JobStatus.SUCCEEDED.value, JobStatus.DEAD.value, JobStatus.CANCELLED.value)

metadata = MetaData()

# Times are stored as UTC epoch seconds (float) so the schema behaves the same on every backend.
jobs = Table(
    "jobs",
    metadata,
    Column("id", String(36), primary_key=True),
    Column("type", String(100), nullable=False),
    Column("payload", JsonType, nullable=False),
    Column("status", String(16), nullable=False),
    Column("attempts", Integer, nullable=False, default=0),  # doubles as the fencing token
    Column("max_attempts", Integer, nullable=False),
    Column("idempotency_key", String(200), unique=True),
    Column("request_hash", String(64)),
    Column("result", JsonType),
    Column("last_error", Text),
    Column("worker_id", String(120)),
    Column("run_at", Float, nullable=False),
    Column("lease_until", Float),
    Column("created_at", Float, nullable=False),
    Column("updated_at", Float, nullable=False),
    Column("started_at", Float),
    Column("finished_at", Float),
)
Index("ix_jobs_status_run_at", jobs.c.status, jobs.c.run_at)
Index("ix_jobs_status_lease_until", jobs.c.status, jobs.c.lease_until)
Index("ix_jobs_created_at", jobs.c.created_at)

# Append-only audit trail of every state transition: invaluable when debugging failures.
job_events = Table(
    "job_events",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("job_id", String(36), nullable=False, index=True),
    Column("at", Float, nullable=False),
    Column("event", String(32), nullable=False),
    Column("attempt", Integer, nullable=False),
    Column("worker_id", String(120)),
    Column("detail", Text),
)

# Deduplication table that makes handler side effects idempotent across redeliveries.
side_effects = Table(
    "side_effects",
    metadata,
    Column("key", String(200), primary_key=True),
    Column("job_id", String(36), nullable=False),
    Column("result", JsonType),
    Column("created_at", Float, nullable=False),
)
