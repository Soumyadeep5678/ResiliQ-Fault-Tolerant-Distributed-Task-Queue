"""Prometheus metrics. The API serves them at /metrics; each worker on its own port."""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

JOBS_ENQUEUED = Counter("resiliq_jobs_enqueued_total", "Jobs accepted by the API", ["type"])
JOBS_STARTED = Counter("resiliq_jobs_started_total", "Job attempts started by workers", ["type"])
JOBS_SUCCEEDED = Counter("resiliq_jobs_succeeded_total", "Jobs completed successfully", ["type"])
JOB_RETRIES = Counter("resiliq_job_retries_total", "Failed attempts that were scheduled for retry", ["type"])
JOBS_DEAD = Counter("resiliq_jobs_dead_total", "Jobs moved to the dead-letter queue", ["type"])
JOBS_DEFERRED = Counter("resiliq_jobs_deferred_total", "Jobs postponed because a circuit breaker was open",
                        ["type"])
DUPLICATE_DELIVERIES = Counter("resiliq_duplicate_deliveries_total",
                               "Deliveries dropped because the job was not claimable (already handled)")
JOBS_RECOVERED = Counter("resiliq_jobs_recovered_total", "Jobs returned to the queue by recovery", ["reason"])

JOB_DURATION = Histogram("resiliq_job_duration_seconds", "Handler run time", ["type", "outcome"],
                         buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60))
WORKER_LAG = Histogram("resiliq_worker_lag_seconds",
                       "Time between a job becoming due and a worker starting it",
                       buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300))

QUEUE_DEPTH = Gauge("resiliq_queue_depth", "Jobs per queue", ["queue"])
WORKERS_ALIVE = Gauge("resiliq_workers_alive", "Workers with a live heartbeat")
CIRCUIT_OPEN = Gauge("resiliq_circuit_open", "1 while the circuit breaker for a job type is open", ["type"])


async def refresh_queue_gauges(broker) -> None:
    depths = await broker.depths()
    for queue in ("ready", "delayed", "processing", "dlq"):
        QUEUE_DEPTH.labels(queue).set(depths[queue])
    WORKERS_ALIVE.set(depths["workers_alive"])
