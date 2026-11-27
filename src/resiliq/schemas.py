"""Request and response models (they also drive the OpenAPI documentation)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from .db import JobStatus


def _ts(value: float | None) -> datetime | None:
    return None if value is None else datetime.fromtimestamp(value, tz=UTC)


class JobCreate(BaseModel):
    model_config = ConfigDict(json_schema_extra={"examples": [
        {"type": "send_email", "payload": {"to": "ada@example.com"}, "max_attempts": 5},
    ]})

    type: str = Field(min_length=1, max_length=100, description="Registered job type, e.g. send_email")
    payload: dict[str, Any] = Field(default_factory=dict, description="Arguments passed to the handler")
    max_attempts: int | None = Field(default=None, ge=1, le=50,
                                     description="Attempts before the job is dead-lettered (default from config)")
    delay_seconds: float = Field(default=0, ge=0, le=7 * 24 * 3600, description="Run no earlier than this")
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=200,
                                        description="Alternative to the Idempotency-Key header")


class JobOut(BaseModel):
    id: str
    type: str
    status: JobStatus
    payload: dict[str, Any]
    attempts: int
    max_attempts: int
    result: Any | None = None
    last_error: str | None = None
    idempotency_key: str | None = None
    run_at: datetime
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> JobOut:
        return cls(
            id=row["id"], type=row["type"], status=row["status"], payload=row["payload"],
            attempts=row["attempts"], max_attempts=row["max_attempts"], result=row["result"],
            last_error=row["last_error"], idempotency_key=row["idempotency_key"],
            run_at=_ts(row["run_at"]), created_at=_ts(row["created_at"]), updated_at=_ts(row["updated_at"]),
            started_at=_ts(row["started_at"]), finished_at=_ts(row["finished_at"]),
        )


class JobPage(BaseModel):
    items: list[JobOut]
    limit: int
    offset: int


class JobEventOut(BaseModel):
    at: datetime
    event: str
    attempt: int
    worker_id: str | None = None
    detail: str | None = None

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> JobEventOut:
        return cls(at=_ts(row["at"]), event=row["event"], attempt=row["attempt"],
                   worker_id=row["worker_id"], detail=row["detail"])


class Stats(BaseModel):
    queues: dict[str, int] = Field(description="ready, delayed, processing and dlq depths in Redis")
    jobs: dict[str, int] = Field(description="Job counts by status in PostgreSQL")
    workers_alive: int
    side_effects: int = Field(description="Idempotent side effects recorded")


class Problem(BaseModel):
    """RFC 7807 problem details."""

    type: str = "about:blank"
    title: str
    status: int
    detail: Any | None = None
    instance: str | None = None
