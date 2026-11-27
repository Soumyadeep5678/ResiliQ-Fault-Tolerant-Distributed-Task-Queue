"""HTTP API. Interactive docs at /docs, OpenAPI schema at /openapi.json.

Run with ``uvicorn resiliq.api:app`` (or the ``resiliq-api`` script).
"""

# Note: no `from __future__ import annotations` here. FastAPI must be able to evaluate the
# Annotated dependency aliases defined inside create_app().

import logging
import uuid
from contextlib import asynccontextmanager
from http import HTTPStatus
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from starlette.exceptions import HTTPException as StarletteHTTPException

from . import __version__, metrics
from .broker import RedisBroker
from .config import Settings
from .db import JobStatus
from .handlers import HandlerRegistry
from .handlers import registry as default_registry
from .logs import configure_logging, request_id_var
from .schemas import JobCreate, JobEventOut, JobOut, JobPage, Problem, Stats
from .store import IdempotencyConflict, JobStore
from .worker import wait_until_ready

logger = logging.getLogger("resiliq.api")

DESCRIPTION = """
A fault-tolerant job queue. Submit a job, and a worker runs it with **retries, exponential
backoff, a dead-letter queue and crash recovery**.

* Send an `Idempotency-Key` header to make submission safe to retry: a repeated key returns
  the original job instead of creating a duplicate.
* Errors use [RFC 7807](https://www.rfc-editor.org/rfc/rfc7807) `application/problem+json`.
"""

PROBLEM_RESPONSES: dict[int | str, dict[str, Any]] = {
    404: {"model": Problem, "description": "Not found"},
    409: {"model": Problem, "description": "Conflict"},
    422: {"model": Problem, "description": "Validation error"},
}


def problem(request: Request, status: int, detail: Any = None) -> JSONResponse:
    body = Problem(title=HTTPStatus(status).phrase, status=status, detail=detail, instance=request.url.path)
    return JSONResponse(jsonable_encoder(body), status_code=status, media_type="application/problem+json")


def create_app(*, settings: Settings | None = None, store: JobStore | None = None,
               broker: RedisBroker | None = None, registry: HandlerRegistry = default_registry) -> FastAPI:
    settings = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        owned = []
        if getattr(app.state, "store", None) is None:
            app.state.store = JobStore.from_url(settings.database_url)
            owned.append(app.state.store.close)
            await wait_until_ready(app.state.store.init_schema, what="postgresql")
        if getattr(app.state, "broker", None) is None:
            app.state.broker = RedisBroker.from_url(settings.redis_url, settings.queue_prefix)
            owned.append(app.state.broker.close)
        yield
        for close in owned:
            await close()

    app = FastAPI(title="ResiliQ", version=__version__, description=DESCRIPTION, lifespan=lifespan,
                  openapi_tags=[{"name": "jobs", "description": "Submit and inspect jobs"},
                                {"name": "dead-letter queue", "description": "Inspect and replay failed jobs"},
                                {"name": "operations", "description": "Health, stats and metrics"}])
    app.state.store = store
    app.state.broker = broker

    def get_store(request: Request) -> JobStore:
        return request.app.state.store

    def get_broker(request: Request) -> RedisBroker:
        return request.app.state.broker

    StoreDep = Annotated[JobStore, Depends(get_store)]
    BrokerDep = Annotated[RedisBroker, Depends(get_broker)]

    async def load(store: JobStore, job_id: str) -> dict[str, Any]:
        job = await store.get(job_id)
        if job is None:
            raise HTTPException(404, f"job {job_id} not found")
        return job

    # ------------------------------------------------------------------ cross-cutting

    @app.middleware("http")
    async def request_id_middleware(request: Request, call_next):
        request_id = request.headers.get("X-Request-ID") or uuid.uuid4().hex
        token = request_id_var.set(request_id)
        try:
            response = await call_next(request)
        finally:
            request_id_var.reset(token)
        response.headers["X-Request-ID"] = request_id
        return response

    @app.exception_handler(StarletteHTTPException)
    async def http_error(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        return problem(request, exc.status_code, exc.detail)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        return problem(request, 422, jsonable_encoder(exc.errors()))

    # ------------------------------------------------------------------ jobs

    @app.post("/v1/jobs", response_model=JobOut, status_code=201, tags=["jobs"],
              responses={200: {"model": JobOut, "description": "Existing job returned for a repeated "
                                                               "Idempotency-Key"}, **PROBLEM_RESPONSES})
    async def submit_job(body: JobCreate, response: Response, store: StoreDep, broker: BrokerDep,
                         idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key",
                                                                       max_length=200)] = None) -> JobOut:
        """Submit a job. It is stored in PostgreSQL first, then its id is pushed to Redis."""
        if body.type not in registry:
            raise HTTPException(422, f"unknown job type '{body.type}'; known types: {', '.join(registry.names())}")
        key = idempotency_key or body.idempotency_key
        max_attempts = body.max_attempts or settings.default_max_attempts
        try:
            job, created = await store.create(body.type, body.payload, max_attempts=max_attempts,
                                              idempotency_key=key, delay_seconds=body.delay_seconds)
        except IdempotencyConflict as exc:
            raise HTTPException(409, str(exc)) from None
        response.headers["Location"] = f"/v1/jobs/{job['id']}"
        if not created:
            response.status_code = 200
            return JobOut.from_row(job)
        try:
            if body.delay_seconds > 0:
                await broker.schedule(job["id"], job["run_at"])
            else:
                await broker.enqueue(job["id"])
        except Exception:
            # The job is safely stored; the workers' orphan sweep will enqueue it.
            logger.warning("job stored but Redis push failed; it will be swept up",
                           extra={"job_id": job["id"]}, exc_info=True)
        metrics.JOBS_ENQUEUED.labels(body.type).inc()
        return JobOut.from_row(job)

    @app.get("/v1/jobs", response_model=JobPage, tags=["jobs"])
    async def list_jobs(store: StoreDep, status: JobStatus | None = None,
                        type: Annotated[str | None, Query(max_length=100)] = None,
                        limit: Annotated[int, Query(ge=1, le=500)] = 50,
                        offset: Annotated[int, Query(ge=0)] = 0) -> JobPage:
        rows = await store.list(status=status.value if status else None, job_type=type, limit=limit, offset=offset)
        return JobPage(items=[JobOut.from_row(r) for r in rows], limit=limit, offset=offset)

    @app.get("/v1/jobs/{job_id}", response_model=JobOut, tags=["jobs"], responses=PROBLEM_RESPONSES)
    async def get_job(job_id: str, store: StoreDep) -> JobOut:
        return JobOut.from_row(await load(store, job_id))

    @app.get("/v1/jobs/{job_id}/events", response_model=list[JobEventOut], tags=["jobs"],
             responses=PROBLEM_RESPONSES)
    async def job_events(job_id: str, store: StoreDep) -> list[JobEventOut]:
        """Audit trail of every state transition, including retries and crash recoveries."""
        await load(store, job_id)
        return [JobEventOut.from_row(e) for e in await store.events(job_id)]

    @app.post("/v1/jobs/{job_id}/cancel", response_model=JobOut, tags=["jobs"], responses=PROBLEM_RESPONSES)
    async def cancel_job(job_id: str, store: StoreDep) -> JobOut:
        """Cancel a job that has not started (queued or waiting to retry)."""
        job = await store.cancel(job_id)
        if job is None:
            current = await load(store, job_id)
            raise HTTPException(409, f"job is {current['status']}; only queued or retrying jobs can be cancelled")
        return JobOut.from_row(job)

    # ------------------------------------------------------------------ dead-letter queue

    @app.get("/v1/dlq", response_model=JobPage, tags=["dead-letter queue"])
    async def list_dead_letters(store: StoreDep, limit: Annotated[int, Query(ge=1, le=500)] = 50,
                                offset: Annotated[int, Query(ge=0)] = 0) -> JobPage:
        rows = await store.list(status=JobStatus.DEAD.value, limit=limit, offset=offset)
        return JobPage(items=[JobOut.from_row(r) for r in rows], limit=limit, offset=offset)

    @app.post("/v1/dlq/{job_id}/replay", response_model=JobOut, tags=["dead-letter queue"],
              responses=PROBLEM_RESPONSES)
    async def replay_dead_letter(job_id: str, store: StoreDep, broker: BrokerDep) -> JobOut:
        """Send a dead-lettered job back to the queue with a fresh attempt budget (e.g. after a fix)."""
        job = await store.replay(job_id)
        if job is None:
            current = await load(store, job_id)
            raise HTTPException(409, f"job is {current['status']}; only dead jobs can be replayed")
        await broker.remove_dlq(job_id)
        await broker.enqueue(job_id)
        return JobOut.from_row(job)

    # ------------------------------------------------------------------ operations

    @app.get("/v1/stats", response_model=Stats, tags=["operations"])
    async def stats(store: StoreDep, broker: BrokerDep) -> Stats:
        depths = await broker.depths()
        workers_alive = depths.pop("workers_alive")
        return Stats(queues=depths, jobs=await store.counts_by_status(), workers_alive=workers_alive,
                     side_effects=await store.effects_count())

    @app.get("/health/live", tags=["operations"])
    async def live() -> dict[str, str]:
        """The process is up (for restart decisions)."""
        return {"status": "ok"}

    @app.get("/health/ready", tags=["operations"], responses={503: {"description": "A dependency is down"}})
    async def ready(store: StoreDep, broker: BrokerDep) -> JSONResponse:
        """PostgreSQL and Redis are reachable (for load-balancer routing)."""
        checks: dict[str, str] = {}
        for name, check in (("postgresql", store.ping), ("redis", broker.ping)):
            try:
                await check()
                checks[name] = "ok"
            except Exception as exc:
                checks[name] = f"error: {type(exc).__name__}"
        healthy = all(v == "ok" for v in checks.values())
        return JSONResponse({"status": "ok" if healthy else "degraded", "checks": checks},
                            status_code=200 if healthy else 503)

    @app.get("/metrics", tags=["operations"], include_in_schema=False)
    async def prometheus_metrics(broker: BrokerDep) -> Response:
        try:
            await metrics.refresh_queue_gauges(broker)
        except Exception:
            logger.warning("could not refresh queue gauges", exc_info=True)
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


app = create_app()


def main() -> None:
    import uvicorn

    settings = Settings()
    configure_logging(settings.log_level)
    uvicorn.run("resiliq.api:app", host=settings.api_host, port=settings.api_port, log_config=None)


if __name__ == "__main__":
    main()
