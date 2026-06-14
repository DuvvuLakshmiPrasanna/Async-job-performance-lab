# Async Job Performance Lab — Cron Polling vs Distributed Redis Queue Workers

A side-by-side implementation and benchmark of two async job processing
patterns:

1. **Cron Pathway** — a PostgreSQL-polling cron service (with optional
   `pg_try_advisory_lock` distributed locking).
2. **Queue Pathway** — a Redis-backed BullMQ worker cluster with priority,
   concurrency, and exponential-backoff retries.

Both pathways share a single `jobs` table so their performance can be
compared apples-to-apples.

## Architecture

| Service                             | Role                                                                                                                                                                                                         |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `api`                               | Express API. `POST /api/export` writes to Postgres and, for `QUEUE` jobs, also pushes onto the BullMQ `export-queue`. Also runs DB migrations on boot and serves the BullBoard dashboard at `/admin/queues`. |
| `cron-worker`                       | Polls Postgres every `CRON_INTERVAL_MS` for `type='CRON' AND status='PENDING'` jobs and processes them sequentially. Uses PostgreSQL advisory locks when `ADVISORY_LOCK_ENABLED=true`.                       |
| `queue-worker-1` / `queue-worker-2` | BullMQ workers (concurrency `QUEUE_CONCURRENCY` each) consuming `export-queue`. Honor job priority, simulate a 20% failure rate, and retry with exponential backoff (5s / 10s / 20s).                        |
| `postgres`                          | Stores the `jobs` and `execution_logs` tables.                                                                                                                                                               |
| `redis`                             | Backs the BullMQ `export-queue`.                                                                                                                                                                             |

### `jobs` table

| Column         | Type    | Notes                                 |
| -------------- | ------- | ------------------------------------- |
| `id`           | UUID    | Primary key                           |
| `type`         | VARCHAR | `CRON` or `QUEUE`                     |
| `priority`     | INT     | 1 (highest) – 10 (lowest), default 10 |
| `status`       | VARCHAR | `PENDING`, `ACTIVE`, `DONE`, `FAILED` |
| `submitted_at` | BIGINT  | Unix ms timestamp of submission       |
| `started_at`   | BIGINT  | Unix ms timestamp processing began    |
| `completed_at` | BIGINT  | Unix ms timestamp processing finished |
| `worker_id`    | VARCHAR | Identifier of the worker/instance     |
| `attempts`     | INT     | Number of processing attempts         |

`execution_logs` records every (job_id, worker_id, executed_at) execution and
is used to prove that advisory locking prevents double-processing of CRON
jobs.

## Quick start

```bash
cp .env.example .env
docker-compose up -d --build
```

Wait for all services to report healthy:

```bash
docker-compose ps
```

The API is available at `http://localhost:3000`, and the BullMQ dashboard
(BullBoard) at `http://localhost:3000/admin/queues`.

## Submitting jobs

```bash
# Queue pathway (near-instant pickup)
curl -X POST http://localhost:3000/api/export \
  -H "Content-Type: application/json" \
  -d '{"type":"QUEUE","priority":1,"user_id":"alice"}'

# Cron pathway (picked up on next poll, every CRON_INTERVAL_MS)
curl -X POST http://localhost:3000/api/export \
  -H "Content-Type: application/json" \
  -d '{"type":"CRON","priority":5,"user_id":"bob"}'
```

Both return:

```json
{ "job_id": "uuid", "status": "PENDING", "type": "QUEUE" }
```

Other useful endpoints:

- `GET /api/jobs?type=QUEUE&status=DONE` — list/filter jobs
- `GET /api/jobs/:id` — single job detail
- `GET /api/stats` — aggregate counts/latency by type+status
- `GET /api/execution-logs` — execution counts per job (advisory lock proof)

## Running the benchmark

The benchmarking script submits `NUM_JOBS` jobs to each pathway via the API,
polls the database until every job is `DONE`/`FAILED`, and writes
`avg_latency_ms`, `p95_latency_ms`, and `total_throughput_jobs_per_min` for
both pathways.

```bash
# From the host, against the docker-compose stack
API_URL=http://localhost:3000 \
DATABASE_URL=postgres://postgres:postgres@localhost:5432/jobsdb \
NUM_JOBS=100 \
npm run benchmark
```

Results are written to:

- `output/benchmarking.json` (required by the grading contract)
- `benchmarking/results.json`

> **Note on run time:** with the default `CRON_INTERVAL_MS=10000` and 2–10s
> of simulated work per job, the Cron pathway processes jobs **strictly
> sequentially**, so 100 jobs can take 10–25+ minutes. For a fast smoke test,
> reduce the batch size, e.g. `NUM_JOBS=5`. The sample results checked into
> `output/benchmarking.json` were produced with a small `NUM_JOBS` for
> demonstration; re-run with `NUM_JOBS=100` for the full 100-job comparison.

## Testing PostgreSQL advisory locks (no double-processing)

1. With `ADVISORY_LOCK_ENABLED=true` (default), scale the cron service to two
   instances:
   ```bash
   docker-compose up -d --scale cron-worker=2
   ```
2. Submit 10 CRON jobs.
3. Query `execution_logs`:
   ```sql
   SELECT job_id, COUNT(*) FROM execution_logs GROUP BY job_id HAVING COUNT(*) > 1;
   ```
   This should return **zero rows** — each job was processed exactly once,
   even with two competing cron instances.
4. To observe the failure mode, set `ADVISORY_LOCK_ENABLED=false` and repeat;
   you may now see `job_id`s with `COUNT(*) > 1`, demonstrating double
   processing.

## Testing the Queue worker crash / stall recovery

1. Submit a few QUEUE jobs.
2. While a job is `ACTIVE` (visible in BullBoard at `/admin/queues` or via
   `GET /api/jobs?status=ACTIVE`), kill one worker:
   ```bash
   docker-compose stop queue-worker
   ```
3. BullMQ's stalled-job detection will return the in-flight job to `waiting`
   after its stall timeout, and the remaining worker(s) will pick it up and
   complete it — visible in BullBoard and in the `jobs` table.
4. By contrast, if you kill `cron-worker` mid-job, the row remains stuck in
   `status='ACTIVE'` indefinitely — the Cron pathway has no automatic
   recovery for an in-flight execution.

## Testing priority ordering

1. Submit 20 jobs with `priority: 10`.
2. While they're still `waiting`, submit 1 job with `priority: 1`.
3. Check `started_at` ordering via `GET /api/jobs?type=QUEUE&status=DONE` (or
   BullBoard) — the priority-1 job is picked up by the next free worker
   ahead of the remaining priority-10 jobs, because BullMQ dequeues the
   lowest-numbered-priority waiting job first.

## Testing retries / exponential backoff

Every QUEUE job has a 20% chance of throwing a simulated error on each
attempt, with `attempts: 3` and `backoff: { type: 'exponential', delay: 5000 }`
— producing retry delays of **5s, 10s, 20s**. After the 3rd failed attempt the
job's `status` is set to `FAILED` and `attempts` will read `3`. Submit enough
jobs (e.g. 50) and inspect `GET /api/jobs?status=FAILED` and
`GET /api/jobs/:id` to see `attempts=3` on failed jobs.

## Configuration (`.env`)

| Variable                      | Default                                             | Description                                         |
| ----------------------------- | --------------------------------------------------- | --------------------------------------------------- |
| `DATABASE_URL`                | `postgres://postgres:postgres@postgres:5432/jobsdb` | Postgres connection string                          |
| `REDIS_URL`                   | `redis://redis:6379`                                | Redis connection string                             |
| `API_PORT`                    | `3000`                                              | API listen port                                     |
| `CRON_INTERVAL_MS`            | `10000`                                             | Cron polling interval                               |
| `ADVISORY_LOCK_ENABLED`       | `true`                                              | Toggle PostgreSQL advisory locking                  |
| `QUEUE_CONCURRENCY`           | `3`                                                 | Jobs processed concurrently per queue worker        |
| `FAILURE_RATE`                | `0.2`                                               | Simulated random failure probability for QUEUE jobs |
| `WORK_MIN_MS` / `WORK_MAX_MS` | `2000` / `10000`                                    | Simulated work duration range                       |

## Technical Analysis: Why the Queue System Outperforms Cron

The benchmark measures `time_to_start = started_at - submitted_at` — i.e.
**task discovery latency**, the time between a client submitting a job and a
worker actually beginning to process it. The two architectures behave very
differently on this metric:

**1. Discovery mechanism.** The Cron pathway is fundamentally a _polling_
system: a job that arrives is invisible to the worker until the next scheduled
tick. With `CRON_INTERVAL_MS=10000`, a job submitted immediately after a tick
must wait up to ~10 seconds before it is even noticed — and that's before any
processing begins. The Queue pathway is _event-driven_: BullMQ workers use a
blocking Redis `BLPOP`/`BZPOPMIN`-style mechanism (via `Worker`'s internal
polling/notification loop) that picks up a newly-added job in low single-digit
milliseconds, regardless of when it arrives relative to any clock tick. This
is why our sample run shows Queue `avg_latency_ms` in the single digits versus
Cron `avg_latency_ms` in the thousands — the Cron number is dominated almost
entirely by "wait for the next tick," while the Queue number reflects only
network/Redis round-trip overhead.

**2. Sequential vs. concurrent processing.** The Cron service processes its
PENDING backlog **one job at a time**, so if multiple jobs are PENDING at a
tick, jobs later in the list inherit the full processing time (2–10s) of every
job ahead of them as additional queueing delay — latency compounds linearly
with backlog size. The Queue pathway processes up to `QUEUE_CONCURRENCY` jobs
_per worker_, and with two worker instances the effective cluster concurrency
is `2 × QUEUE_CONCURRENCY = 6`. A large backlog therefore drains roughly six
times faster, which is reflected in the much higher
`total_throughput_jobs_per_min` for the Queue pathway.

**3. Failure handling and observability.** The Cron pathway has no automatic
retry mechanism — a job that throws simply gets marked `FAILED` and a worker
crash mid-job leaves the row stuck in `ACTIVE` forever, with no built-in
recovery. The Queue pathway gets automatic retries with exponential backoff
"for free" from BullMQ, plus stalled-job recovery if a worker dies mid-job,
plus a real-time dashboard (BullBoard) for free — all of which would require
substantial custom code to replicate on top of Cron + Postgres.

**4. Where Cron still wins.** The Cron pathway requires no additional
infrastructure (no Redis), is simple to reason about, and its fixed-interval
nature makes it ideal for maintenance-style tasks (backups, log cleanup, batch
reports) where sub-second latency is irrelevant and a predictable, low-rate
polling cadence is actually _desirable_ (it naturally rate-limits load on the
database). For anything user-facing or latency-sensitive — exactly the
scenario this lab simulates — the Queue pathway's event-driven dispatch and
horizontal worker scaling make it the clear winner.

## Repository layout

```
.
├── docker-compose.yml
├── Dockerfile
├── .env.example
├── submission.json
├── package.json
├── migrations/
│   ├── init.sql
│   └── migrate.js
├── src/
│   ├── config.js
│   ├── db.js
│   ├── redisClient.js
│   ├── api/server.js
│   ├── cron/cronService.js
│   ├── queue/queue.js
│   ├── queue/worker.js
│   └── utils/simulateWork.js
├── benchmarking/
│   ├── benchmark.js
│   └── results.json
└── output/
    └── benchmarking.json
```
