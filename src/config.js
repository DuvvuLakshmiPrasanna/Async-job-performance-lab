require('dotenv').config();

function toBool(val, fallback) {
  if (val === undefined || val === null || val === '') return fallback;
  return String(val).toLowerCase() === 'true';
}

module.exports = {
  databaseUrl: process.env.DATABASE_URL || 'postgres://postgres:postgres@localhost:5432/jobsdb',
  redisUrl: process.env.REDIS_URL || 'redis://localhost:6379',

  apiPort: parseInt(process.env.API_PORT || process.env.PORT || '3000', 10),

  cronIntervalMs: parseInt(process.env.CRON_INTERVAL_MS || '10000', 10),
  advisoryLockEnabled: toBool(process.env.ADVISORY_LOCK_ENABLED ?? process.env.ENABLE_ADVISORY_LOCKS, true),

  queueConcurrency: parseInt(process.env.QUEUE_CONCURRENCY || '3', 10),
  failureRate: parseFloat(process.env.FAILURE_RATE || '0.2'),

  workMinMs: parseInt(process.env.WORK_MIN_MS || '2000', 10),
  workMaxMs: parseInt(process.env.WORK_MAX_MS || '10000', 10),

  // Unique identifier for this process instance. Override per-container via
  // the WORKER_ID environment variable so logs / execution_logs rows can be
  // attributed to a specific worker/container.
  workerId: process.env.WORKER_ID || `worker-${process.pid}`,
};
