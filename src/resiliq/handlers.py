"""Job handlers: the code that does the work for each job type.

A handler is ``async def handler(payload: dict, ctx: JobContext) -> result``. It signals failures
by raising RetryableError (try again later) or PermanentError (send to the DLQ). Any other
exception is treated as retryable.

Delivery is at-least-once, so a handler may run more than once for the same job. Wrap
external side effects in ``ctx.once(key, fn)`` to make them idempotent.
"""

from __future__ import annotations

import asyncio
import hashlib
import random
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .errors import PermanentError, RetryableError

if TYPE_CHECKING:
    from .store import JobStore


@dataclass
class JobContext:
    job_id: str
    job_type: str
    attempt: int
    max_attempts: int
    worker_id: str
    store: JobStore

    async def once(self, key: str, fn: Callable[[], Awaitable[Any]]) -> tuple[Any, bool]:
        """Run `fn` at most once per `key` across all deliveries and workers.

        Returns (result, first_time). On a redelivery the stored result is returned without
        calling `fn` again.
        """
        existing = await self.store.get_effect(key)
        if existing is not None:
            return existing["result"], False
        result = await fn()
        if await self.store.record_effect(key, self.job_id, result):
            return result, True
        # Another delivery recorded the effect first; report the winner's result.
        existing = await self.store.get_effect(key)
        return (existing["result"] if existing else result), False


Handler = Callable[[dict[str, Any], JobContext], Awaitable[Any]]


class HandlerRegistry:
    def __init__(self) -> None:
        self._handlers: dict[str, Handler] = {}

    def register(self, name: str) -> Callable[[Handler], Handler]:
        def decorator(fn: Handler) -> Handler:
            if name in self._handlers:
                raise ValueError(f"handler '{name}' is already registered")
            self._handlers[name] = fn
            return fn
        return decorator

    def get(self, name: str) -> Handler:
        return self._handlers[name]

    def __contains__(self, name: object) -> bool:
        return name in self._handlers

    def names(self) -> list[str]:
        return sorted(self._handlers)


registry = HandlerRegistry()


# ---------------------------------------------------------------------------- demo handlers

@registry.register("echo")
async def echo(payload: dict[str, Any], ctx: JobContext) -> dict[str, Any]:
    """Returns its payload."""
    return payload


@registry.register("sleep")
async def sleep(payload: dict[str, Any], ctx: JobContext) -> dict[str, Any]:
    """Simulates I/O-bound work: {"seconds": 0.1}."""
    seconds = float(payload.get("seconds", 0.1))
    if not 0 <= seconds <= 300:
        raise PermanentError("seconds must be between 0 and 300")
    await asyncio.sleep(seconds)
    return {"slept": seconds}


@registry.register("flaky")
async def flaky(payload: dict[str, Any], ctx: JobContext) -> dict[str, Any]:
    """Simulates a flaky dependency.

    {"fail_times": n}       fail the first n attempts, then succeed (deterministic)
    {"failure_rate": 0.3}   fail each attempt with this probability
    """
    if "fail_times" in payload:
        if ctx.attempt <= int(payload["fail_times"]):
            raise RetryableError(f"simulated transient failure on attempt {ctx.attempt}")
    elif random.random() < float(payload.get("failure_rate", 0.5)):
        raise RetryableError("simulated transient failure")
    return {"succeeded_on_attempt": ctx.attempt}


@registry.register("fail")
async def fail(payload: dict[str, Any], ctx: JobContext) -> None:
    """Always fails permanently: a poison message."""
    raise PermanentError(str(payload.get("reason", "simulated permanent failure")))


@registry.register("send_email")
async def send_email(payload: dict[str, Any], ctx: JobContext) -> dict[str, Any]:
    """Simulates an external side effect that must happen exactly once per job:
    {"to": "a@b.com", "latency": 0.05}."""
    to = payload.get("to")
    if not isinstance(to, str) or "@" not in to:
        raise PermanentError("payload.to must be an email address")
    latency = float(payload.get("latency", 0.02))

    async def deliver() -> dict[str, Any]:
        await asyncio.sleep(latency)
        return {"to": to, "message_id": str(uuid.uuid4())}

    result, first_time = await ctx.once(f"email:{ctx.job_id}", deliver)
    return {**result, "deduplicated": not first_time}


@registry.register("hash")
async def hash_data(payload: dict[str, Any], ctx: JobContext) -> dict[str, Any]:
    """CPU-bound work, run in a thread so the event loop stays responsive:
    {"data": "abc", "rounds": 10000}."""
    data = str(payload.get("data", ""))
    rounds = int(payload.get("rounds", 1000))
    if not 1 <= rounds <= 5_000_000:
        raise PermanentError("rounds must be between 1 and 5,000,000")

    def work() -> str:
        digest = data.encode()
        for _ in range(rounds):
            digest = hashlib.sha256(digest).digest()
        return digest.hex()

    return {"sha256": await asyncio.to_thread(work), "rounds": rounds}
