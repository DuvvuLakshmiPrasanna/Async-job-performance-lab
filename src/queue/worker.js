/**
 * Queue Worker (Phase 4)
 * ----------------------
 * Distributed BullMQ worker for the "Queue Pathway".
 *
 *  - Concurrency: processes up to QUEUE_CONCURRENCY (default 3) jobs at
 *    once, per worker process. Run multiple instances of this file (see
 *    docker-compose.yml: queue-worker / queue-worker-2) to get a true
 *    distributed cluster.
 *  - Priority: jobs are added to the queue with a `priority` value
 *    (1 = highest ... 10 = lowest). BullMQ's priority queue guarantees a
 *    lower-numbered priority job is picked up before higher-numbered
 *    priority jobs that are still `waiting`.
 *  - Retries / backoff: jobs are configured (in src/api/server.js) with
 *    attempts=3 and exponential backoff starting at 5000ms, producing the
 *    5s / 10s / 20s retry sequence. ~20% of attempts fail randomly here to
 *    exercise that retry path. After the 3rd failed attempt the job's DB row
 *    is marked FAILED.
 *  - Crash recovery: if this process is killed mid-job, BullMQ's stalled-job
 *    detection will return the job to `waiting` after the configured stall
 *    timeout so another worker can pick it up.
 */

const { Worker } = require('bullmq');
const connection = require('../redisClient');
const db = require('../db');
const config = require('../config');
const { randomWorkDuration, sleep } = require('../utils/simulateWork');

const WORKER_ID = config.workerId;

const worker = new Worker(
  'export-queue',
  async (job) => {
    const jobId = job.data.jobId;
    const attemptNumber = job.attemptsMade + 1;
    const startedAt = Date.now();

    // Only record started_at / increment attempts on the *first* attempt so
    // that time_to_start measures the original submission -> first pickup
    // latency, while `attempts` still tracks every try.
    if (attemptNumber === 1) {
      await db.query(
        `UPDATE jobs
            SET status = 'ACTIVE', started_at = $1, worker_id = $2, attempts = attempts + 1
          WHERE id = $3`,
        [startedAt, WORKER_ID, jobId]
      );
    } else {
      await db.query(
        `UPDATE jobs
            SET status = 'ACTIVE', worker_id = $1, attempts = attempts + 1
          WHERE id = $2`,
        [WORKER_ID, jobId]
      );
    }

    console.log(
      `[QUEUE][${WORKER_ID}] Started job ${jobId} (priority=${job.opts.priority}, attempt ${attemptNumber}/${job.opts.attempts})`
    );

    // Phase 2: simulate work (2 - 10 seconds).
    const duration = randomWorkDuration(config.workMinMs, config.workMaxMs);
    await sleep(duration);

    // Phase 4 requirement: ~20% random failure simulation, retried with
    // exponential backoff by BullMQ (5s, 10s, 20s).
    if (Math.random() < config.failureRate) {
      console.warn(`[QUEUE][${WORKER_ID}] Simulated failure for job ${jobId} (attempt ${attemptNumber})`);
      throw new Error('Simulated random failure');
    }

    const completedAt = Date.now();
    await db.query(`UPDATE jobs SET status = 'DONE', completed_at = $1 WHERE id = $2`, [completedAt, jobId]);

    console.log(`[QUEUE][${WORKER_ID}] Completed job ${jobId} in ${duration}ms`);
    return { jobId, duration };
  },
  {
    connection,
    concurrency: config.queueConcurrency,
  }
);

worker.on('completed', (job) => {
  console.log(`[QUEUE][${WORKER_ID}] Job ${job.data.jobId} completed.`);
});

worker.on('failed', async (job, err) => {
  if (!job) return;
  const jobId = job.data.jobId;
  const maxAttempts = job.opts.attempts || 1;

  console.error(
    `[QUEUE][${WORKER_ID}] Job ${jobId} failed on attempt ${job.attemptsMade}/${maxAttempts}: ${err.message}`
  );

  if (job.attemptsMade >= maxAttempts) {
    // Final failure: mark the job as permanently FAILED.
    await db.query(`UPDATE jobs SET status = 'FAILED' WHERE id = $1`, [jobId]);
    console.error(`[QUEUE][${WORKER_ID}] Job ${jobId} marked FAILED after ${job.attemptsMade} attempts.`);
  } else {
    // BullMQ will automatically re-queue this job after the exponential
    // backoff delay. Reflect that in the DB so dashboards show PENDING
    // (awaiting retry) rather than a stale ACTIVE state.
    await db.query(`UPDATE jobs SET status = 'PENDING' WHERE id = $1`, [jobId]);
  }
});

worker.on('error', (err) => {
  console.error(`[QUEUE][${WORKER_ID}] Worker error:`, err.message);
});

console.log(
  `[QUEUE][${WORKER_ID}] Started. concurrency=${config.queueConcurrency} failureRate=${config.failureRate}`
);
