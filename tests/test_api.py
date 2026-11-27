import time
from http import HTTPStatus

import httpx
import pytest

from resiliq.api import create_app


@pytest.fixture
async def client(store, broker, settings):
    app = create_app(settings=settings, store=store, broker=broker)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        yield c


async def submit(client, **body):
    body.setdefault("type", "echo")
    return await client.post("/v1/jobs", json=body)


async def test_submit_job_returns_201_and_enqueues(client, broker):
    response = await submit(client, payload={"x": 1})
    assert response.status_code == 201
    job = response.json()
    assert job["status"] == "queued" and job["payload"] == {"x": 1} and job["max_attempts"] == 3
    assert response.headers["Location"] == f"/v1/jobs/{job['id']}"
    assert await broker.reserve("w", 0.1) == job["id"]


async def test_delayed_job_goes_to_delayed_queue(client, broker):
    job = (await submit(client, delay_seconds=60)).json()
    assert await broker.is_delayed(job["id"])
    assert await broker.ready_depth() == 0


async def test_idempotency_key_header_deduplicates(client, broker):
    first = await client.post("/v1/jobs", json={"type": "echo"}, headers={"Idempotency-Key": "abc"})
    second = await client.post("/v1/jobs", json={"type": "echo"}, headers={"Idempotency-Key": "abc"})
    assert (first.status_code, second.status_code) == (201, 200)
    assert first.json()["id"] == second.json()["id"]
    assert await broker.ready_depth() == 1  # enqueued only once


async def test_idempotency_key_in_body(client):
    a = await submit(client, idempotency_key="body-key")
    b = await submit(client, idempotency_key="body-key")
    assert a.json()["id"] == b.json()["id"]


async def test_reused_idempotency_key_with_different_body_is_409(client):
    await client.post("/v1/jobs", json={"type": "echo", "payload": {"a": 1}}, headers={"Idempotency-Key": "k"})
    response = await client.post("/v1/jobs", json={"type": "echo", "payload": {"a": 2}},
                                 headers={"Idempotency-Key": "k"})
    assert response.status_code == 409
    assert response.headers["content-type"] == "application/problem+json"


async def test_unknown_job_type_is_422(client):
    response = await submit(client, type="nope")
    assert response.status_code == 422
    assert "unknown job type" in response.json()["detail"]


@pytest.mark.parametrize("body", [
    {},
    {"type": ""},
    {"type": "echo", "max_attempts": 0},
    {"type": "echo", "delay_seconds": -1},
    {"type": "echo", "payload": "not-an-object"},
])
async def test_invalid_bodies_are_rejected_with_problem_details(client, body):
    response = await client.post("/v1/jobs", json=body)
    assert response.status_code == 422
    problem = response.json()
    assert problem["status"] == 422 and problem["title"] == HTTPStatus(422).phrase
    assert problem["instance"] == "/v1/jobs"


async def test_get_job_and_404(client):
    job = (await submit(client)).json()
    assert (await client.get(f"/v1/jobs/{job['id']}")).json()["id"] == job["id"]
    missing = await client.get("/v1/jobs/nope")
    assert missing.status_code == 404 and missing.json()["title"] == "Not Found"


async def test_list_jobs_with_filters(client):
    await submit(client, type="echo")
    await submit(client, type="sleep", payload={"seconds": 0})
    page = (await client.get("/v1/jobs", params={"type": "sleep"})).json()
    assert [j["type"] for j in page["items"]] == ["sleep"]
    assert len((await client.get("/v1/jobs", params={"status": "queued"})).json()["items"]) == 2
    assert (await client.get("/v1/jobs", params={"status": "bogus"})).status_code == 422
    assert (await client.get("/v1/jobs", params={"limit": 0})).status_code == 422


async def test_job_events(client):
    job = (await submit(client)).json()
    events = (await client.get(f"/v1/jobs/{job['id']}/events")).json()
    assert [e["event"] for e in events] == ["created"]
    assert (await client.get("/v1/jobs/nope/events")).status_code == 404


async def test_cancel_job(client, store):
    job = (await submit(client)).json()
    response = await client.post(f"/v1/jobs/{job['id']}/cancel")
    assert response.status_code == 200 and response.json()["status"] == "cancelled"
    again = await client.post(f"/v1/jobs/{job['id']}/cancel")
    assert again.status_code == 409


async def test_dlq_list_and_replay(client, store, broker):
    job = (await submit(client, type="fail")).json()
    await store.claim(job["id"], "w1", 30)
    await store.mark_dead(job["id"], 1, "PermanentError: boom")
    await broker.r.delete(broker.ready)
    await broker.push_dlq(job["id"])

    dead = (await client.get("/v1/dlq")).json()["items"]
    assert [j["id"] for j in dead] == [job["id"]]

    replayed = await client.post(f"/v1/dlq/{job['id']}/replay")
    assert replayed.status_code == 200 and replayed.json()["status"] == "queued"
    assert replayed.json()["attempts"] == 0
    assert await broker.reserve("w", 0.1) == job["id"]
    assert (await broker.depths())["dlq"] == 0
    assert (await client.post(f"/v1/dlq/{job['id']}/replay")).status_code == 409


async def test_stats(client, broker):
    await submit(client)
    await broker.schedule("x", time.time() + 60)
    stats = (await client.get("/v1/stats")).json()
    assert stats["queues"]["ready"] == 1 and stats["queues"]["delayed"] == 1
    assert stats["jobs"]["queued"] == 1 and stats["side_effects"] == 0


async def test_health_endpoints(client):
    assert (await client.get("/health/live")).json() == {"status": "ok"}
    ready = await client.get("/health/ready")
    assert ready.status_code == 200
    assert ready.json()["checks"] == {"postgresql": "ok", "redis": "ok"}


async def test_readiness_reports_redis_outage(client, broker):
    async def down():
        raise ConnectionError("redis down")

    broker.ping = down
    response = await client.get("/health/ready")
    assert response.status_code == 503
    assert response.json()["checks"]["redis"].startswith("error")


async def test_job_is_kept_when_redis_push_fails(client, broker, store):
    async def down(job_id):
        raise ConnectionError("redis down")

    broker.enqueue = down
    response = await submit(client)
    assert response.status_code == 201  # durably stored; the worker sweep will enqueue it
    assert await store.get(response.json()["id"]) is not None


async def test_metrics_endpoint(client):
    await submit(client)
    text = (await client.get("/metrics")).text
    for name in ("resiliq_jobs_enqueued_total", "resiliq_queue_depth", "resiliq_workers_alive",
                 "resiliq_job_retries_total", "resiliq_worker_lag_seconds"):
        assert name in text


async def test_request_id_is_echoed(client):
    response = await client.get("/health/live", headers={"X-Request-ID": "trace-1"})
    assert response.headers["X-Request-ID"] == "trace-1"
    assert len((await client.get("/health/live")).headers["X-Request-ID"]) == 32


async def test_openapi_documents_all_routes(client):
    paths = (await client.get("/openapi.json")).json()["paths"]
    for path in ("/v1/jobs", "/v1/jobs/{job_id}", "/v1/jobs/{job_id}/events", "/v1/jobs/{job_id}/cancel",
                 "/v1/dlq", "/v1/dlq/{job_id}/replay", "/v1/stats", "/health/ready"):
        assert path in paths
