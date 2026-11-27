import asyncio
import time

import pytest

from resiliq.db import JobStatus
from resiliq.store import IdempotencyConflict


async def create(store, job_type="echo", payload=None, **kwargs):
    kwargs.setdefault("max_attempts", 3)
    job, _ = await store.create(job_type, payload or {}, **kwargs)
    return job


async def test_create_and_get(store):
    job = await create(store, payload={"x": 1})
    loaded = await store.get(job["id"])
    assert loaded["status"] == JobStatus.QUEUED
    assert loaded["payload"] == {"x": 1}
    assert loaded["attempts"] == 0
    assert [e["event"] for e in await store.events(job["id"])] == ["created"]


async def test_get_missing_returns_none(store):
    assert await store.get("does-not-exist") is None


async def test_idempotency_key_returns_original_job(store):
    first, created1 = await store.create("echo", {"a": 1}, max_attempts=3, idempotency_key="k1")
    second, created2 = await store.create("echo", {"a": 1}, max_attempts=3, idempotency_key="k1")
    assert created1 and not created2
    assert second["id"] == first["id"]


async def test_idempotency_key_with_different_body_conflicts(store):
    await store.create("echo", {"a": 1}, max_attempts=3, idempotency_key="k1")
    with pytest.raises(IdempotencyConflict):
        await store.create("echo", {"a": 2}, max_attempts=3, idempotency_key="k1")


async def test_concurrent_submissions_with_same_key_create_one_job(store):
    results = await asyncio.gather(*[
        store.create("echo", {"n": 1}, max_attempts=3, idempotency_key="same") for _ in range(10)])
    assert len({job["id"] for job, _ in results}) == 1
    assert sum(created for _, created in results) == 1


async def test_claim_leases_job_and_bumps_attempt(store):
    job = await create(store)
    claimed = await store.claim(job["id"], "w1", lease_seconds=30)
    assert claimed["status"] == JobStatus.RUNNING
    assert claimed["attempts"] == 1
    assert claimed["worker_id"] == "w1"
    assert claimed["lease_until"] > time.time()


async def test_second_claim_is_rejected(store):
    job = await create(store)
    assert await store.claim(job["id"], "w1", 30)
    assert await store.claim(job["id"], "w2", 30) is None


async def test_job_cannot_be_claimed_before_run_at(store):
    job = await create(store, delay_seconds=60)
    assert await store.claim(job["id"], "w1", 30) is None


async def test_complete_requires_matching_fence(store):
    job = await create(store)
    claimed = await store.claim(job["id"], "w1", 30)
    assert not await store.complete(job["id"], claimed["attempts"] + 1, {"r": 1})
    assert await store.complete(job["id"], claimed["attempts"], {"r": 1})
    done = await store.get(job["id"])
    assert done["status"] == JobStatus.SUCCEEDED and done["result"] == {"r": 1}
    assert done["finished_at"] is not None


async def test_stale_worker_cannot_overwrite_new_owner(store):
    job = await create(store)
    await store.claim(job["id"], "slow", lease_seconds=0.01)
    await asyncio.sleep(0.05)
    await store.recover_expired_leases()
    second = await store.claim(job["id"], "fast", 30)
    assert second["attempts"] == 2
    assert not await store.complete(job["id"], 1, {"from": "slow"})  # fenced off
    assert await store.complete(job["id"], 2, {"from": "fast"})
    assert (await store.get(job["id"]))["result"] == {"from": "fast"}


async def test_retry_later_sets_backoff_time(store):
    job = await create(store)
    await store.claim(job["id"], "w1", 30)
    run_at = time.time() + 10
    assert await store.retry_later(job["id"], 1, "boom", run_at)
    loaded = await store.get(job["id"])
    assert loaded["status"] == JobStatus.RETRYING
    assert loaded["run_at"] == pytest.approx(run_at)
    assert loaded["last_error"] == "boom"


async def test_mark_dead(store):
    job = await create(store)
    await store.claim(job["id"], "w1", 30)
    assert await store.mark_dead(job["id"], 1, "poison")
    assert (await store.get(job["id"]))["status"] == JobStatus.DEAD


async def test_defer_does_not_consume_an_attempt(store):
    job = await create(store)
    await store.claim(job["id"], "w1", 30)
    assert await store.defer(job["id"], 1, time.time(), "breaker open")
    loaded = await store.get(job["id"])
    assert loaded["status"] == JobStatus.RETRYING and loaded["attempts"] == 0


async def test_cancel_only_before_running(store):
    queued = await create(store)
    running = await create(store)
    await store.claim(running["id"], "w1", 30)
    assert (await store.cancel(queued["id"]))["status"] == JobStatus.CANCELLED
    assert await store.cancel(running["id"]) is None
    assert await store.claim(queued["id"], "w1", 30) is None


async def test_replay_resets_dead_job(store):
    job = await create(store)
    await store.claim(job["id"], "w1", 30)
    await store.mark_dead(job["id"], 1, "poison")
    replayed = await store.replay(job["id"])
    assert replayed["status"] == JobStatus.QUEUED and replayed["attempts"] == 0
    assert await store.replay(job["id"]) is None  # no longer dead


async def test_expired_lease_requeues_job(store):
    job = await create(store)
    await store.claim(job["id"], "w1", lease_seconds=0.01)
    await asyncio.sleep(0.05)
    requeued, dead = await store.recover_expired_leases()
    assert requeued == [job["id"]] and dead == []
    loaded = await store.get(job["id"])
    assert loaded["status"] == JobStatus.QUEUED and "lease expired" in loaded["last_error"]


async def test_expired_lease_on_last_attempt_dead_letters(store):
    job = await create(store, max_attempts=1)
    await store.claim(job["id"], "w1", lease_seconds=0.01)
    await asyncio.sleep(0.05)
    requeued, dead = await store.recover_expired_leases()
    assert requeued == [] and dead == [job["id"]]
    assert (await store.get(job["id"]))["status"] == JobStatus.DEAD


async def test_live_lease_is_not_recovered(store):
    job = await create(store)
    await store.claim(job["id"], "w1", lease_seconds=30)
    assert await store.recover_expired_leases() == ([], [])


async def test_expire_leases_of_dead_workers(store):
    mine = await create(store)
    other = await create(store)
    await store.claim(mine["id"], "dead-worker", lease_seconds=3600)
    await store.claim(other["id"], "live-worker", lease_seconds=3600)
    assert await store.expire_leases_of(["dead-worker"]) == 1
    requeued, _ = await store.recover_expired_leases()
    assert requeued == [mine["id"]]
    assert (await store.get(other["id"]))["status"] == JobStatus.RUNNING


async def test_orphan_candidates(store):
    old = await create(store)
    await create(store, delay_seconds=60)
    candidates = await store.orphan_candidates(cutoff=time.time() + 1)
    assert candidates == [old["id"]]


async def test_counts_by_status(store):
    a = await create(store)
    await create(store)
    await store.claim(a["id"], "w1", 30)
    counts = await store.counts_by_status()
    assert counts["queued"] == 1 and counts["running"] == 1 and counts["succeeded"] == 0


async def test_list_filters_by_status_and_type(store):
    await create(store, job_type="echo")
    await create(store, job_type="sleep")
    assert len(await store.list()) == 2
    assert [j["type"] for j in await store.list(job_type="sleep")] == ["sleep"]
    assert await store.list(status="dead") == []


async def test_side_effect_recorded_once(store):
    assert await store.record_effect("email:1", "job-1", {"id": "m1"})
    assert not await store.record_effect("email:1", "job-1", {"id": "m2"})
    assert (await store.get_effect("email:1"))["result"] == {"id": "m1"}
    assert await store.effects_count() == 1


async def test_event_trail_records_transitions(store):
    job = await create(store)
    await store.claim(job["id"], "w1", 30)
    await store.retry_later(job["id"], 1, "boom", time.time())
    await store.claim(job["id"], "w1", 30)
    await store.complete(job["id"], 2, {})
    events = [e["event"] for e in await store.events(job["id"])]
    assert events == ["created", "started", "retry_scheduled", "started", "succeeded"]
