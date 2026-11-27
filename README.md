# ResiliQ

![CI](https://github.com/Soumyadeep5678/ResiliQ/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/python-3.11%2B-blue)
![License](https://img.shields.io/badge/license-MIT-green)

ResiliQ is a **fault-tolerant distributed task queue** built with **FastAPI, Redis, PostgreSQL and Docker**.
It is designed so that **no job is lost and no side effect happens twice**, even when workers are killed
with `SIGKILL` in the middle of a job.

| Measured result | |
| --- | --- |
| Throughput | **22,272 jobs/min** (371 jobs/s) across 3 workers |
| Chaos test | **2,000 / 2,000 jobs completed, 0 lost, 0 duplicate side effects** with 6 workers `SIGKILL`ed mid-run |
| Recovery | Jobs of a killed worker re-run within about one heartbeat TTL (15 s) |
| Tests | **108 pytest cases**, run against SQLite + fake Redis **and** real PostgreSQL 16 + Redis 7 |

<sub>Measured with `scripts/loadtest.py` and `scripts/chaos.py` against `docker compose`, on an Apple M5 (10 cores).</sub>

## Features

- **At-least-once delivery with a reliable queue.** Workers take jobs with Redis `BLMOVE` into a
  per-worker processing list. A crashed worker's jobs are still there, and they are returned to the queue
  once its heartbeat expires.
- **PostgreSQL as the source of truth.** Every state change is a conditional `UPDATE`. Jobs are *leased* to
  workers, and the attempt number is a **fencing token**: a worker that was presumed dead cannot overwrite
  the result of the worker that took over.
- **Idempotency on both ends.**
  - *Producers* send an `Idempotency-Key` header. Repeating the request returns the original job, and
    reusing a key with a different body returns `409`.
  - *Workers* wrap side effects in `ctx.once(key, fn)`, which is backed by a deduplication table, so a
    redelivered job never sends the same email twice.
- **Retries with exponential backoff and jitter** (`base * 2^n`, capped, equal jitter). Transient and
  permanent errors are classified separately, and handlers have timeouts.
- **Dead-letter queue.** Jobs that exhaust their attempts, or fail permanently, go to the DLQ. You can
  inspect them with `GET /v1/dlq` and replay them with `POST /v1/dlq/{id}/replay`.
- **Per-job-type circuit breaker.** When a dependency keeps failing, jobs are deferred without burning
  their retry budget.
- **Self-healing.** One worker, elected with a Redis lock, runs recovery. It promotes due retries,
  recovers dead workers' jobs, requeues expired leases, and re-enqueues jobs that were committed to
  PostgreSQL but never reached Redis.
- **Observability.**
  - Structured JSON logs that carry `job_id`, `worker_id` and `request_id`.
  - Prometheus metrics, including queue depth, retry rate, worker lag, job duration, DLQ, recoveries and
    breaker state.
  - Six alert rules.
  - Liveness and readiness health checks.
- **Operable API.** OpenAPI docs at `/docs`, RFC 7807 `problem+json` errors, a per-job event audit trail,
  cancellation, and graceful shutdown on `SIGTERM`.

## Architecture

```
            POST /v1/jobs                        +------------------------------+
 client ---------------------> FastAPI API ----> |  PostgreSQL (source of truth) |
                                 |   1. INSERT   |  jobs · job_events · effects  |
                                 |   2. LPUSH id +------------------------------+
                                 v                     ^  claim / complete / retry
                      +------------------------+       |  (conditional UPDATEs,
                      | Redis                  |       |   fencing token)
                      |  ready      (LIST)     |  BLMOVE  +-----------+
                      |  delayed    (ZSET)     | -------> | worker xN |---- /metrics :9100
                      |  processing:<w> (LIST) |  <-ack-- +-----------+
                      |  heartbeat:<w>  (TTL)  |               |
                      |  dlq        (LIST)     |   maintenance (one elected worker):
                      +------------------------+   promote due retries · recover dead workers
                                                    · expire leases · sweep orphans
```

Job lifecycle:

```
queued --claim--> running --ok--> succeeded
   ^                 |  \--permanent error / attempts exhausted--> dead --replay--> queued
   |                 \--transient error--> retrying --(backoff)--> queued
   +--- lease expired / worker died
queued|retrying --cancel--> cancelled
```

The [design document](docs/DESIGN.md) explains each decision and walks through what happens in **every
failure scenario**: a worker killed mid-job, a hung worker, Redis data loss, a PostgreSQL outage, the API
crashing between commit and enqueue, duplicate submits, poison messages and dependency outages.

## Quick start

```bash
docker compose up -d --build        # postgres, redis, api, 3 workers, prometheus
open http://localhost:8000/docs     # interactive API docs

curl -X POST localhost:8000/v1/jobs \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: welcome-42' \
  -d '{"type": "send_email", "payload": {"to": "ada@example.com"}}'

curl localhost:8000/v1/stats
```

Built-in demo job types: `echo`, `sleep`, `flaky` (fails N times or at a rate), `fail` (a poison
message), `send_email` (an idempotent side effect) and `hash` (CPU-bound work).

> **On a USB or exFAT drive on macOS?** The drive's `._*` metadata files break `docker build`. Clone the
> repository onto your internal disk first.

### Reproduce the numbers

```bash
pip install httpx
python scripts/loadtest.py --jobs 5000 --type sleep --seconds 0.05   # throughput
python scripts/chaos.py --jobs 2000 --kills 6                        # kill workers, verify nothing lost
```

## API

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/v1/jobs` | Submit a job (`Idempotency-Key` header supported). Returns `201`, or `200` for a repeated key. |
| `GET` | `/v1/jobs` | List jobs, filtered by `status` and `type`, with pagination |
| `GET` | `/v1/jobs/{id}` | Job status, attempts, result and last error |
| `GET` | `/v1/jobs/{id}/events` | Audit trail: created, started, retry_scheduled, lease_expired, … |
| `POST` | `/v1/jobs/{id}/cancel` | Cancel a job that has not started |
| `GET` | `/v1/dlq` | Dead-lettered jobs |
| `POST` | `/v1/dlq/{id}/replay` | Requeue a dead job with a fresh attempt budget |
| `GET` | `/v1/stats` | Queue depths, counts by status, live workers |
| `GET` | `/health/live`, `/health/ready` | Liveness; readiness (checks PostgreSQL and Redis, returns `503` if either is down) |
| `GET` | `/metrics` | Prometheus metrics |

## Metrics and alerts

| Metric | Meaning |
| --- | --- |
| `resiliq_queue_depth{queue}` | ready / delayed / processing / dlq |
| `resiliq_job_retries_total`, `resiliq_jobs_started_total` | retry rate = retries ÷ started |
| `resiliq_worker_lag_seconds` | time from a job becoming due to a worker starting it |
| `resiliq_job_duration_seconds{type,outcome}` | handler latency |
| `resiliq_jobs_dead_total`, `resiliq_jobs_recovered_total{reason}` | DLQ entries; crash recoveries |
| `resiliq_workers_alive`, `resiliq_circuit_open{type}` | worker liveness; breaker state |

The alert rules in [`deploy/alerts.yml`](deploy/alerts.yml) cover:
- no live workers
- a growing backlog
- p95 worker lag above 30 s
- a retry rate above 20%
- new dead letters
- a circuit breaker that stays open

Prometheus runs at http://localhost:9090.

## Development

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest                                   # SQLite + in-memory Redis: no services needed

# the same suite against real services
docker run -d -p 5432:5432 -e POSTGRES_USER=resiliq -e POSTGRES_PASSWORD=resiliq postgres:16-alpine
docker run -d -p 6379:6379 redis:7-alpine
RESILIQ_TEST_DATABASE_URL=postgresql+asyncpg://resiliq:resiliq@localhost:5432/resiliq \
RESILIQ_TEST_REDIS_URL=redis://localhost:6379/0 pytest
```

Add a job type by registering a handler:

```python
from resiliq.handlers import registry
from resiliq.errors import RetryableError, PermanentError

@registry.register("charge_card")
async def charge_card(payload, ctx):
    if "amount" not in payload:
        raise PermanentError("amount is required")          # straight to the DLQ
    result, first_time = await ctx.once(f"charge:{ctx.job_id}", lambda: gateway.charge(payload))
    return result                                            # never charged twice
```

Every setting can be overridden with a `RESILIQ_*` environment variable; see [`.env.example`](.env.example).

## Project layout

```
src/resiliq/
  api.py        FastAPI app: routes, RFC 7807 errors, request ids, health, /metrics
  worker.py     worker loop, retries/backoff/DLQ, circuit breaker, maintenance & recovery
  store.py      PostgreSQL job store: leases, fencing tokens, idempotency, audit trail
  broker.py     Redis reliable queue: BLMOVE, delayed ZSET, heartbeats, leader lock
  handlers.py   handler registry, JobContext.once() for idempotent side effects
  backoff.py    exponential backoff with jitter
  breaker.py    circuit breaker
  metrics.py    Prometheus metrics
  logs.py       JSON logging with job/worker/request context
tests/          108 pytest cases (store, broker, worker, chaos, API)
scripts/        loadtest.py, chaos.py
deploy/         Prometheus config and alert rules
docs/DESIGN.md  design decisions and failure-scenario analysis
```

## Credits

ResiliQ is a ground-up redesign. Its multi-queue retry and dead-letter layout, error classification and
circuit breaking were inspired by AsyncTaskFlow by Robert Alexander (MIT License). See [NOTICE](NOTICE).
