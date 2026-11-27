# ResiliQ design

## Goals

1. **No lost jobs.** A job accepted by the API (HTTP 201) eventually reaches a terminal state
   (`succeeded`, `dead` or `cancelled`), even if any process is killed at any moment.
2. **No duplicate effects.** Delivery is *at-least-once*. Together with idempotent handlers, the result is
   *effectively-once*.
3. **Bounded damage from bad input and bad dependencies.** Poison messages are isolated in a dead-letter
   queue. A failing dependency trips a circuit breaker instead of burning every job's retry budget.
4. **Operable.** Every failure is visible in metrics, structured logs and a per-job audit trail.

## Key decisions

### PostgreSQL is the source of truth; Redis only carries ids

Redis is fast for queueing but is not a durable system of record. ResiliQ therefore stores every job, and
every state transition, in PostgreSQL, while Redis holds only job ids: what to do next and who is doing
it. If Redis loses data, the jobs can be rebuilt from PostgreSQL. The *orphan sweep* does exactly that.

*Trade-off:* every state change costs a database write. That is the right default for jobs that matter
(payments, emails). Throughput is still about 22k jobs/min on a laptop with 3 workers.

### Reliable queue with `BLMOVE` instead of `BLPOP`

With `BLPOP`, a job id exists only in the worker's memory between the pop and the completion. If the
worker is killed in that window, the job is gone. `BLMOVE ready -> processing:<worker>` moves the id
atomically into a per-worker list, and it is removed (`LREM`) only after the outcome is written to
PostgreSQL. A crashed worker's list survives in Redis.

### Heartbeats, leases and fencing tokens

- Each worker refreshes `heartbeat:<worker>` with a TTL of 15 s. When the key expires, the worker is
  presumed dead. Its processing list goes back to the ready queue, and its PostgreSQL leases are ended
  immediately.
- `claim` is a conditional `UPDATE ... WHERE status IN ('queued','retrying') RETURNING *`. It gives the
  job a **lease** (`lease_until`) and increments `attempts`. If the claim matches no row, the delivery is
  a duplicate and is dropped.
- Every later transition (`complete`, `retry_later`, `mark_dead`, `defer`) carries
  `WHERE status='running' AND attempts=:fence`. Suppose a worker was only *slow*: it stalled through a
  long GC pause or a network partition, its job was re-claimed by someone else, and then it came back. Its
  write now matches zero rows, so it cannot overwrite the new owner's result. This is the classic fencing
  token pattern.
- The lease (60 s) is longer than the handler timeout (30 s), and the config validator enforces this.
  That guarantees a healthy job never loses its lease while running.

### Idempotency at both ends

- **Producer side.** An `Idempotency-Key` header, enforced by a unique index. The request body is hashed.
  The same key with the same body returns the original job (`200`); a different body returns `409`. Ten
  concurrent identical submissions create exactly one job (this is tested).
- **Consumer side.** `ctx.once(key, fn)` records each side effect in a `side_effects` table whose primary
  key is the effect key. A redelivered job finds the record and returns the stored result instead of
  repeating the effect. The chaos test checks that the number of side effects equals the number of jobs.
  For a truly external effect, such as a real email API, pass the same key to the provider as its own
  idempotency key, so the window between "provider accepted" and "row recorded" is also covered.

### Retries: classification, exponential backoff, jitter

| Failure | Treatment |
| --- | --- |
| `RetryableError`, timeout, unexpected exception | retry after `min(cap, base * 2^(n-1))`, with equal jitter |
| `PermanentError`, unknown job type | dead-letter immediately: retrying will not help |
| attempts exhausted | dead-letter, keeping the last error and the full event trail |

Jitter spreads out the retries of jobs that failed together. Without it, they would all hit a recovering
dependency at the same instant (a thundering herd). *Equal* jitter, `[ceiling/2, ceiling]`, rather than
*full* jitter keeps a guaranteed minimum wait, so the delay still grows with each attempt.

Retries wait in a Redis sorted set scored by `run_at`. The maintenance pass moves due entries back to the
ready queue. A due retry goes to the *front* of the queue, so a backlog of new work does not starve it.

### Circuit breaker per job type

After *N* consecutive transient failures of one job type, that type's breaker opens. Jobs that arrive
while it is open are **deferred**: they are rescheduled for when the breaker will half-open, without
counting as an attempt. Once the cool-down has passed, a single trial job runs. Success closes the
breaker; failure re-opens it. Other job types are unaffected.

### One elected maintenance runner

Recovery is run by whichever worker holds `lock:maintenance`. The lock is acquired with `SET NX PX` and
renewed by its owner. This avoids N workers racing over the same recovery work. If the leader dies, the
lock expires and another worker takes over within a few seconds.

## Failure scenarios

| Scenario | What happens | Result |
| --- | --- | --- |
| **Worker `SIGKILL`ed mid-job** | Its heartbeat expires after at most 15 s. The leader moves its `processing` list back to `ready` and ends its leases. Another worker claims the job with a new fencing token, and `ctx.once` skips effects that already happened. | Job completes, effect happens once (chaos-tested: 6 kills, 2,000/2,000) |
| **Worker hangs (alive, stuck)** | The handler timeout raises after 30 s and the job is retried. If the whole process is wedged, its heartbeat stops and the scenario above applies. | Job completes on another worker |
| **Worker slow, returns after takeover** | Its `complete` carries a stale fencing token and matches no rows. The result is discarded and logged as `stale`. | New owner's result wins |
| **Graceful shutdown (`SIGTERM`, deploys)** | The worker stops taking jobs and finishes in-flight ones (30 s grace). Anything unfinished stays un-acked and is recovered. | No interruption |
| **API crashes between `COMMIT` and `LPUSH`** | The job is in PostgreSQL but not in Redis. When the ready queue is empty, the orphan sweep re-enqueues claimable jobs that have been due for more than 30 s. | Job runs, slightly late |
| **Redis restarts / loses data** | AOF persistence is enabled. Anything still lost is re-enqueued by the orphan sweep, and running jobs are covered by lease expiry. | Jobs run, slightly late |
| **Redis down at submit time** | The job is still committed and the API still returns `201`; the sweep enqueues it later. `/health/ready` reports `503` so load balancers can react. | Accepted work is not lost |
| **PostgreSQL down** | The API returns `5xx`, so the client retries, safely, thanks to the `Idempotency-Key`. A worker that cannot claim a job returns the id to Redis (`requeue`) and backs off. | Nothing lost; processing resumes |
| **Duplicate submission** (client retry) | The unique `idempotency_key` returns the existing job. | One job |
| **Duplicate delivery** (recovery races) | `claim` matches no row and the delivery is dropped (`resiliq_duplicate_deliveries_total`). | Runs once |
| **Poison message** | `PermanentError` sends it to the DLQ immediately, where it can be inspected and replayed after a fix. | Queue keeps flowing |
| **Dependency outage** | Retries back off exponentially. After *N* failures the breaker defers jobs without spending attempts, and the `ResiliQCircuitOpen` alert fires. | Jobs resume when the dependency recovers |

## Known limitations and next steps

- **Priorities and fairness:** there is a single FIFO queue. Next step: per-priority lists, or weighted
  round-robin across tenants.
- **Lease renewal:** leases are not extended while a job runs, so the lease must exceed the handler
  timeout (this is enforced). Long-running jobs would need a lease-renewal heartbeat.
- **Schema migrations** are created at startup with `create_all`. A production deployment would use
  Alembic.
- **Rate limiting** per job type, for example a token bucket in Redis, would complement the breaker when
  a dependency has a hard quota.
