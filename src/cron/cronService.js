/**
 * Cron Service (Phase 3)
 * ----------------------
 * Polls PostgreSQL every `CRON_INTERVAL_MS` for jobs where type='CRON' and
 * status='PENDING', and processes them sequentially, one at a time.
 *
 * Advisory Locking:
 * When ADVISORY_LOCK_ENABLED=true, before processing a job this service
 * calls `pg_try_advisory_lock(hashtext(<job_id>))` to claim an exclusive,
 * application-level lock for that job's UUID. If another Cron instance
 * already holds the lock, `pg_try_advisory_lock` returns false and this
 * instance skips the job. The lock is released with `pg_advisory_unlock`
 * once processing finishes (success or failure).
 *
 * `hashtext()` deterministically maps the UUID string to a 32-bit integer,
 * which is accepted by the single-argument `pg_try_advisory_lock(bigint)`
 * form.
 *
 * Toggling ADVISORY_LOCK_ENABLED=false and running two instances of this
 * service simultaneously demonstrates "double processing": both instances
 * may pick up and process the same row, which will show up as multiple rows
 * for the same job_id in `execution_logs`.
 */

const db = require('../db');
const config = require('../config');
const { randomWorkDuration, sleep } = require('../utils/simulateWork');

const WORKER_ID = config.workerId;

async function tryLock(client, jobId) {
  if (!config.advisoryLockEnabled) return true;
  const { rows } = await client.query('SELECT pg_try_advisory_lock(hashtext($1)) AS locked', [jobId]);
  return rows[0].locked;
}

async function unlock(client, jobId) {
  if (!config.advisoryLockEnabled) return;
  await client.query('SELECT pg_advisory_unlock(hashtext($1))', [jobId]);
}

async function processJob(client, job) {
  const locked = await tryLock(client, job.id);
  if (!locked) {
    console.log(`[CRON][${WORKER_ID}] Job ${job.id} is locked by another instance, skipping.`);
    return;
  }

  try {
    // Re-check the row is still PENDING in case another instance (without
    // advisory locking enabled) already grabbed it between our SELECT and
    // now.
    const { rows } = await client.query(
      `SELECT id FROM jobs WHERE id = $1 AND status = 'PENDING'`,
      [job.id]
    );
    if (!rows[0]) {
      console.log(`[CRON][${WORKER_ID}] Job ${job.id} no longer PENDING, skipping.`);
      return;
    }

    const startedAt = Date.now();
    await client.query(
      `UPDATE jobs
         SET status = 'ACTIVE', started_at = $1, worker_id = $2, attempts = attempts + 1
       WHERE id = $3`,
      [startedAt, WORKER_ID, job.id]
    );
    console.log(`[CRON][${WORKER_ID}] Started job ${job.id} at ${startedAt}`);

    // Phase 2: simulate work (2 - 10 seconds).
    const duration = randomWorkDuration(config.workMinMs, config.workMaxMs);
    await sleep(duration);

    const completedAt = Date.now();
    await client.query(
      `UPDATE jobs SET status = 'DONE', completed_at = $1 WHERE id = $2`,
      [completedAt, job.id]
    );

    await client.query(
      `INSERT INTO execution_logs (job_id, worker_id, executed_at) VALUES ($1, $2, $3)`,
      [job.id, WORKER_ID, startedAt]
    );

    console.log(`[CRON][${WORKER_ID}] Completed job ${job.id} in ${duration}ms`);
  } catch (err) {
    console.error(`[CRON][${WORKER_ID}] Error processing job ${job.id}:`, err.message);
    try {
      await client.query(`UPDATE jobs SET status = 'FAILED' WHERE id = $1`, [job.id]);
    } catch (updateErr) {
      console.error(`[CRON][${WORKER_ID}] Failed to mark job ${job.id} as FAILED:`, updateErr.message);
    }
  } finally {
    await unlock(client, job.id);
  }
}

async function tick() {
  const client = await db.connect();
  try {
    const { rows: jobs } = await client.query(
      `SELECT id, priority, submitted_at
         FROM jobs
        WHERE type = 'CRON' AND status = 'PENDING'
        ORDER BY priority ASC, submitted_at ASC`
    );

    if (jobs.length === 0) {
      console.log(`[CRON][${WORKER_ID}] Tick: no PENDING CRON jobs.`);
      return;
    }

    console.log(`[CRON][${WORKER_ID}] Tick: found ${jobs.length} PENDING CRON job(s).`);

    // Phase 3 requirement: process jobs sequentially, one by one.
    for (const job of jobs) {
      await processJob(client, job);
    }
  } catch (err) {
    console.error(`[CRON][${WORKER_ID}] Tick error:`, err.message);
  } finally {
    client.release();
  }
}

console.log(
  `[CRON][${WORKER_ID}] Starting Cron service. interval=${config.cronIntervalMs}ms ` +
  `advisoryLockEnabled=${config.advisoryLockEnabled}`
);

// Run immediately on startup, then on the configured interval.
tick();
setInterval(tick, config.cronIntervalMs);
