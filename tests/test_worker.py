import asyncio
import random

import pytest

from conftest import eventually
from resiliq.db import JobStatus
from resiliq.errors import RetryableError
from resiliq.handlers import HandlerRegistry, registry
from resiliq.worker import Worker


async def submit(store, broker, job_type, payload=None, max_attempts=3):
    job, _ = await store.create(job_type, payload or {}, max_attempts=max_attempts)
    await broker.enqueue(job["id"])
    return job["id"]


async def deliver(worker, broker):
    """Reserve the next job and process it synchronously (no background loops)."""
    job_id = await broker.reserve(worker.worker_id, 0.1)
    assert job_id is not None
    return await worker.process(job_id)


async def run_until_terminal(worker, broker, store, job_id, max_deliveries=20):
    """Drive one job through retries by promoting its backoff timer by hand."""
    outcomes = []
    for _ in range(max_deliveries):
        job = await store.get(job_id)
        if job["status"] in ("succeeded", "dead", "cancelled"):
            return outcomes
        await asyncio.sleep(0.06)  # longer than the 0.05s backoff cap in tests
        await broker.promote_due()
        if await broker.ready_depth():
            outcomes.append(await deliver(worker, broker))
    raise AssertionError(f"job did not finish: {outcomes}")


@pytest.fixture
def worker(store, broker, settings):
    return Worker(store, broker, settings=settings, worker_id="w1")


async def test_successful_job(worker, store, broker):
    job_id = await submit(store, broker, "echo", {"hello": "world"})
    assert await deliver(worker, broker) == "succeeded"
    job = await store.get(job_id)
    assert job["status"] == JobStatus.SUCCEEDED and job["result"] == {"hello": "world"}
    assert await broker.r.llen(broker.processing("w1")) == 0  # acknowledged


async def test_transient_failures_are_retried_then_succeed(worker, store, broker):
    job_id = await submit(store, broker, "flaky", {"fail_times": 2}, max_attempts=5)
    outcomes = [await deliver(worker, broker)] + await run_until_terminal(worker, broker, store, job_id)
    assert outcomes == ["retry", "retry", "succeeded"]
    job = await store.get(job_id)
    assert job["attempts"] == 3 and job["result"] == {"succeeded_on_attempt": 3}


async def test_retry_is_scheduled_in_delayed_queue(worker, store, broker):
    job_id = await submit(store, broker, "flaky", {"fail_times": 1})
    assert await deliver(worker, broker) == "retry"
    assert await broker.is_delayed(job_id)
    job = await store.get(job_id)
    assert job["status"] == JobStatus.RETRYING and "simulated transient failure" in job["last_error"]


async def test_exhausted_retries_go_to_dead_letter_queue(worker, store, broker):
    job_id = await submit(store, broker, "flaky", {"fail_times": 99}, max_attempts=3)
    outcomes = [await deliver(worker, broker)] + await run_until_terminal(worker, broker, store, job_id)
    assert outcomes == ["retry", "retry", "dead"]
    job = await store.get(job_id)
    assert job["status"] == JobStatus.DEAD and "gave up after 3 attempts" in job["last_error"]
    assert await broker.r.lrange(broker.dlq, 0, -1) == [job_id]


async def test_permanent_error_skips_retries(worker, store, broker):
    job_id = await submit(store, broker, "fail", {"reason": "bad input"}, max_attempts=5)
    assert await deliver(worker, broker) == "dead"
    job = await store.get(job_id)
    assert job["attempts"] == 1 and job["last_error"] == "PermanentError: bad input"


async def test_timeout_is_retried(worker, store, broker):
    job_id = await submit(store, broker, "sleep", {"seconds": 5})  # job timeout is 0.5s in tests
    assert await deliver(worker, broker) == "retry"
    assert "TimeoutError" in (await store.get(job_id))["last_error"]


async def test_unexpected_exception_is_retried(store, broker, settings):
    custom = HandlerRegistry()

    @custom.register("buggy")
    async def buggy(payload, ctx):
        raise KeyError("missing")

    worker = Worker(store, broker, settings=settings, registry=custom, worker_id="w1")
    job_id = await submit(store, broker, "buggy")
    assert await deliver(worker, broker) == "retry"
    assert "KeyError" in (await store.get(job_id))["last_error"]


async def test_unknown_job_type_is_dead_lettered(store, broker, settings):
    worker = Worker(store, broker, settings=settings, registry=HandlerRegistry(), worker_id="w1")
    job_id = await submit(store, broker, "echo")
    assert await deliver(worker, broker) == "dead"
    assert "no handler registered" in (await store.get(job_id))["last_error"]


async def test_duplicate_delivery_is_dropped(worker, store, broker):
    job_id = await submit(store, broker, "echo")
    await broker.enqueue(job_id)  # the same id delivered twice
    assert await deliver(worker, broker) == "succeeded"
    assert await deliver(worker, broker) == "skipped"
    assert (await store.get(job_id))["attempts"] == 1


async def test_cancelled_job_is_not_run(worker, store, broker):
    job_id = await submit(store, broker, "echo")
    await store.cancel(job_id)
    assert await deliver(worker, broker) == "skipped"
    assert (await store.get(job_id))["status"] == JobStatus.CANCELLED


async def test_redelivered_completed_job_does_not_repeat_side_effect(worker, store, broker):
    job_id = await submit(store, broker, "send_email", {"to": "ada@example.com", "latency": 0})
    assert await deliver(worker, broker) == "succeeded"
    assert (await store.get(job_id))["result"]["deduplicated"] is False
    await broker.enqueue(job_id)  # e.g. recovered from a worker that died right after completing
    assert await deliver(worker, broker) == "skipped"
    assert await store.effects_count() == 1


async def test_effect_is_not_repeated_when_job_reruns(store, broker, settings):
    """A crash after the email was sent but before completion re-runs the handler; ctx.once dedupes."""
    worker = Worker(store, broker, settings=settings, worker_id="w1")
    job_id = await submit(store, broker, "send_email", {"to": "ada@example.com", "latency": 0}, max_attempts=5)
    job = await store.claim(job_id, "crashed", lease_seconds=0.01)
    from resiliq.handlers import JobContext

    ctx = JobContext(job_id, "send_email", job["attempts"], 5, "crashed", store)
    await registry.get("send_email")({"to": "ada@example.com", "latency": 0}, ctx)  # effect happens...
    await asyncio.sleep(0.05)  # ...then the worker dies before completing; its lease expires
    requeued, _ = await store.recover_expired_leases()
    assert requeued == [job_id]
    await broker.r.delete(broker.ready)
    await broker.enqueue(job_id)
    assert await deliver(worker, broker) == "succeeded"
    assert (await store.get(job_id))["result"]["deduplicated"] is True
    assert await store.effects_count() == 1


async def test_circuit_breaker_defers_without_consuming_attempts(store, broker, settings):
    worker = Worker(store, broker, settings=settings, worker_id="w1")
    failing = [await submit(store, broker, "flaky", {"fail_times": 99}, max_attempts=10) for _ in range(3)]
    for _ in failing:
        assert await deliver(worker, broker) == "retry"
    assert worker.breaker("flaky").state == "open"
    healthy = await submit(store, broker, "flaky", {"fail_times": 0}, max_attempts=10)
    assert await deliver(worker, broker) == "deferred"
    job = await store.get(healthy)
    assert job["status"] == JobStatus.RETRYING and job["attempts"] == 0
    assert await broker.is_delayed(healthy)


async def test_circuit_breaker_is_per_job_type(store, broker, settings):
    worker = Worker(store, broker, settings=settings, worker_id="w1")
    for _ in range(3):
        await submit(store, broker, "flaky", {"fail_times": 99}, max_attempts=10)
        await deliver(worker, broker)
    await submit(store, broker, "echo", {"ok": True})
    assert await deliver(worker, broker) == "succeeded"


async def test_stale_worker_result_is_discarded(store, broker, settings):
    slow_settings = settings.model_copy(update={"lease_seconds": 0.1, "job_timeout_seconds": 0.05})
    worker = Worker(store, broker, settings=slow_settings, worker_id="slow")
    job_id = await submit(store, broker, "echo")
    job = await store.claim(job_id, "slow", 0.01)
    await asyncio.sleep(0.05)
    await store.recover_expired_leases()
    await store.claim(job_id, "fast", 30)  # another worker owns it now
    assert await worker._execute(job) == "stale"
    assert (await store.get(job_id))["worker_id"] == "fast"


# ---------------------------------------------------------------------------- recovery


async def test_maintenance_recovers_jobs_of_dead_worker(store, broker, settings):
    job_id = await submit(store, broker, "echo")
    await broker.register_worker("dead", ttl=0.01)
    await broker.reserve("dead", 0.1)
    await store.claim(job_id, "dead", lease_seconds=0.01)
    await asyncio.sleep(0.05)
    survivor = Worker(store, broker, settings=settings, worker_id="survivor")
    summary = await survivor.maintenance_once()
    assert summary["recovered"] == 1 and summary["requeued"] == 1
    # The id is now queued twice (Redis recovery + lease recovery); it must run exactly once.
    assert await broker.ready_depth() == 2
    outcomes = [await deliver(survivor, broker), await deliver(survivor, broker)]
    assert outcomes == ["succeeded", "skipped"]
    assert (await store.get(job_id))["attempts"] == 2  # the crashed attempt counts


async def test_dead_worker_job_is_requeued_without_waiting_for_lease(store, broker, settings):
    job_id = await submit(store, broker, "echo")
    await broker.register_worker("dead", ttl=0.01)
    await broker.reserve("dead", 0.1)
    await store.claim(job_id, "dead", lease_seconds=3600)  # a lease that would last an hour
    await asyncio.sleep(0.05)  # ...but the heartbeat is gone
    survivor = Worker(store, broker, settings=settings, worker_id="survivor")
    assert (await survivor.maintenance_once())["requeued"] == 1
    outcomes = [await deliver(survivor, broker) for _ in range(await broker.ready_depth())]
    assert "succeeded" in outcomes
    assert (await store.get(job_id))["status"] == JobStatus.SUCCEEDED


async def test_maintenance_promotes_due_retries(store, broker, settings, worker):
    job_id = await submit(store, broker, "flaky", {"fail_times": 1})
    await deliver(worker, broker)
    await asyncio.sleep(0.06)
    assert (await worker.maintenance_once())["promoted"] == 1
    assert await deliver(worker, broker) == "succeeded"
    assert (await store.get(job_id))["attempts"] == 2


async def test_orphaned_job_is_swept_back_into_queue(store, broker, settings, worker):
    # Committed to PostgreSQL, but the push to Redis never happened (API crashed in between).
    job, _ = await store.create("echo", {"n": 1}, max_attempts=3)
    await asyncio.sleep(settings.stale_queued_seconds + 0.05)
    assert (await worker.maintenance_once())["orphans"] == 1
    assert await deliver(worker, broker) == "succeeded"


async def test_sweep_skips_jobs_waiting_for_backoff(store, broker, settings, worker):
    job, _ = await store.create("echo", {}, max_attempts=3)
    await broker.schedule(job["id"], 0)  # still in the delayed set, not yet promoted
    await asyncio.sleep(settings.stale_queued_seconds + 0.05)
    await broker.r.zadd(broker.delayed, {job["id"]: 9e9})  # pretend it is due far in the future
    assert (await worker.maintenance_once())["orphans"] == 0


# ---------------------------------------------------------------------------- full runs


async def test_worker_pool_processes_many_jobs(store, broker, settings):
    ids = [await submit(store, broker, "echo", {"i": i}) for i in range(60)]
    workers = [Worker(store, broker, settings=settings, worker_id=f"w{i}") for i in range(3)]
    for w in workers:
        await w.start()

    async def all_done():
        return (await store.counts_by_status())["succeeded"] == len(ids)

    await eventually(all_done)
    for w in workers:
        await w.stop()
    assert await broker.depths() == {"ready": 0, "delayed": 0, "processing": 0, "dlq": 0, "workers_alive": 0}


async def test_graceful_stop_finishes_in_flight_job(store, broker, settings):
    worker = Worker(store, broker, settings=settings, worker_id="w1")
    job_id = await submit(store, broker, "sleep", {"seconds": 0.2})
    await worker.start()

    async def running():
        return (await store.get(job_id))["status"] == JobStatus.RUNNING

    await eventually(running)
    await worker.stop()
    assert (await store.get(job_id))["status"] == JobStatus.SUCCEEDED


async def test_no_jobs_lost_when_workers_are_killed_mid_run(store, broker, settings):
    """Chaos test: SIGKILL-style crashes while jobs are in flight. Every job must still complete,
    and every email side effect must be recorded exactly once."""
    total = 120
    for i in range(total):
        await submit(store, broker, "send_email", {"to": f"user{i}@example.com", "latency": 0.03}, max_attempts=10)
    workers = [Worker(store, broker, settings=settings, worker_id=f"w{i}") for i in range(3)]
    for w in workers:
        await w.start()

    rng = random.Random(42)
    for round_ in range(4):
        await asyncio.sleep(0.15)
        victim = rng.randrange(len(workers))
        await workers[victim].crash()
        workers[victim] = Worker(store, broker, settings=settings, worker_id=f"w{victim}-restart{round_}")
        await workers[victim].start()

    async def all_done():
        return (await store.counts_by_status())["succeeded"] == total

    await eventually(all_done, timeout=30)
    for w in workers:
        await w.stop()

    counts = await store.counts_by_status()
    assert counts["succeeded"] == total
    assert counts["dead"] == 0 and counts["running"] == 0 and counts["queued"] == 0
    assert await store.effects_count() == total  # exactly one email per job


async def test_handler_signature_errors_surface_as_retryable(store, broker, settings):
    custom = HandlerRegistry()

    @custom.register("transient")
    async def transient(payload, ctx):
        raise RetryableError("upstream 503")

    worker = Worker(store, broker, settings=settings, registry=custom, worker_id="w1")
    job_id = await submit(store, broker, "transient", max_attempts=1)
    assert await deliver(worker, broker) == "dead"
    assert "RetryableError: upstream 503" in (await store.get(job_id))["last_error"]
