import time


async def test_queue_is_fifo(broker):
    for job_id in ("a", "b", "c"):
        await broker.enqueue(job_id)
    assert [await broker.reserve("w1", 0.1) for _ in range(3)] == ["a", "b", "c"]


async def test_reserve_times_out_when_empty(broker):
    assert await broker.reserve("w1", 0.05) is None


async def test_reserved_job_stays_in_processing_until_acked(broker, redis_client):
    await broker.enqueue("a")
    assert await broker.reserve("w1", 0.1) == "a"
    assert await redis_client.lrange(broker.processing("w1"), 0, -1) == ["a"]
    await broker.ack("w1", "a")
    assert await redis_client.llen(broker.processing("w1")) == 0


async def test_requeue_returns_job_to_front(broker):
    await broker.enqueue("a")
    await broker.enqueue("b")
    assert await broker.reserve("w1", 0.1) == "a"
    await broker.requeue("w1", "a")
    assert await broker.reserve("w1", 0.1) == "a"


async def test_promote_due_moves_only_due_jobs(broker):
    now = time.time()
    await broker.schedule("due", now - 1)
    await broker.schedule("later", now + 60)
    assert await broker.promote_due(now) == 1
    assert await broker.reserve("w1", 0.1) == "due"
    assert await broker.is_delayed("later")
    assert not await broker.is_delayed("due")


async def test_dead_worker_jobs_are_recovered(broker):
    await broker.register_worker("w1", ttl=0.05)
    await broker.enqueue("a")
    await broker.reserve("w1", 0.1)
    # w1 "crashes": its heartbeat expires and is never renewed
    await broker.r.delete(broker.heartbeat_key("w1"))
    assert await broker.recover_dead_workers() == {"w1": ["a"]}
    assert await broker.reserve("w2", 0.1) == "a"
    assert "w1" not in await broker.r.smembers(broker.workers)


async def test_live_worker_jobs_are_not_recovered(broker):
    await broker.register_worker("w1", ttl=30)
    await broker.enqueue("a")
    await broker.reserve("w1", 0.1)
    assert await broker.recover_dead_workers() == {}


async def test_graceful_deregister_with_empty_processing_list(broker):
    await broker.register_worker("w1", ttl=30)
    await broker.deregister_worker("w1")
    assert await broker.r.smembers(broker.workers) == set()


async def test_maintenance_lock_has_single_owner(broker):
    assert await broker.try_lock("w1", ttl=5)
    assert not await broker.try_lock("w2", ttl=5)
    assert await broker.try_lock("w1", ttl=5)  # owner renews
    await broker.release_lock("w1")
    assert await broker.try_lock("w2", ttl=5)


async def test_release_lock_by_non_owner_is_ignored(broker):
    assert await broker.try_lock("w1", ttl=5)
    await broker.release_lock("w2")
    assert not await broker.try_lock("w2", ttl=5)


async def test_depths(broker):
    await broker.register_worker("w1", ttl=30)
    await broker.enqueue("a")
    await broker.enqueue("b")
    await broker.reserve("w1", 0.1)
    await broker.schedule("c", time.time() + 60)
    await broker.push_dlq("d")
    assert await broker.depths() == {"ready": 1, "delayed": 1, "processing": 1, "dlq": 1, "workers_alive": 1}
    await broker.remove_dlq("d")
    assert (await broker.depths())["dlq"] == 0
