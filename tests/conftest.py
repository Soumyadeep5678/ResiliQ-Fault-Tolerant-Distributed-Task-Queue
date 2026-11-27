"""Test fixtures.

By default the tests run against SQLite and an in-memory fake Redis, so they need no services.
Set RESILIQ_TEST_DATABASE_URL and RESILIQ_TEST_REDIS_URL to run the same tests against real
PostgreSQL and Redis (CI does both).
"""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import Awaitable, Callable

import fakeredis
import pytest
import redis.asyncio as aioredis

from resiliq.broker import RedisBroker
from resiliq.config import Settings
from resiliq.store import JobStore


@pytest.fixture
def settings() -> Settings:
    """Everything shrunk to milliseconds so failure and recovery paths run quickly."""
    return Settings(
        database_url="unused", redis_url="unused",
        default_max_attempts=3, backoff_base_seconds=0.01, backoff_cap_seconds=0.05,
        job_timeout_seconds=0.5, lease_seconds=1.0, worker_concurrency=4,
        reserve_timeout_seconds=0.05, shutdown_grace_seconds=2.0,
        heartbeat_interval_seconds=0.05, heartbeat_ttl_seconds=0.3,
        maintenance_interval_seconds=0.05, stale_queued_seconds=0.2,
        breaker_failure_threshold=3, breaker_reset_seconds=0.3,
    )


@pytest.fixture
async def store(tmp_path):
    url = os.environ.get("RESILIQ_TEST_DATABASE_URL") or f"sqlite+aiosqlite:///{tmp_path / 'resiliq.db'}"
    job_store = JobStore.from_url(url)
    await job_store.drop_schema()
    await job_store.init_schema()
    yield job_store
    await job_store.close()


@pytest.fixture
async def redis_client():
    url = os.environ.get("RESILIQ_TEST_REDIS_URL")
    if url:
        client = aioredis.from_url(url, decode_responses=True)
        await client.flushdb()
    else:
        client = fakeredis.FakeAsyncRedis(server=fakeredis.FakeServer(), decode_responses=True)
    yield client
    await client.aclose()


@pytest.fixture
def broker(redis_client) -> RedisBroker:
    return RedisBroker(redis_client, prefix="test")


async def eventually(predicate: Callable[[], Awaitable[bool]], timeout: float = 15.0, interval: float = 0.05) -> None:
    """Poll an async predicate until it is true or the timeout expires."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await predicate():
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")
