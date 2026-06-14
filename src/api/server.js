const express = require('express');
const { v4: uuidv4 } = require('uuid');

const { createBullBoard } = require('@bull-board/api');
const { BullMQAdapter } = require('@bull-board/api/bullMQAdapter');
const { ExpressAdapter } = require('@bull-board/express');

const db = require('../db');
const config = require('../config');
const exportQueue = require('../queue/queue');

const app = express();
app.use(express.json());

// ---------------------------------------------------------------------------
// Observability: BullBoard dashboard (Requirement: integrate a dashboard like
// BullBoard / Flower that shows real-time job statistics for the Queue
// pathway). Available at /admin/queues.
// ---------------------------------------------------------------------------
const serverAdapter = new ExpressAdapter();
serverAdapter.setBasePath('/admin/queues');

createBullBoard({
  queues: [new BullMQAdapter(exportQueue)],
  serverAdapter,
});

app.use('/admin/queues', serverAdapter.getRouter());

// ---------------------------------------------------------------------------
// Health check
// ---------------------------------------------------------------------------
app.get('/health', async (req, res) => {
  try {
    await db.query('SELECT 1');
    res.json({ status: 'ok' });
  } catch (err) {
    res.status(503).json({ status: 'error', error: err.message });
  }
});

// ---------------------------------------------------------------------------
// Requirement 1: POST /api/export
// ---------------------------------------------------------------------------
app.post('/api/export', async (req, res) => {
  try {
    const { type, priority, user_id } = req.body || {};

    if (type !== 'CRON' && type !== 'QUEUE') {
      return res.status(400).json({ error: "type must be 'CRON' or 'QUEUE'" });
    }

    let jobPriority = priority === undefined || priority === null ? 10 : Number(priority);
    if (!Number.isInteger(jobPriority) || jobPriority < 1 || jobPriority > 10) {
      return res.status(400).json({ error: 'priority must be an integer between 1 and 10' });
    }

    const id = uuidv4();
    const submittedAt = Date.now();

    await db.query(
      `INSERT INTO jobs (id, type, priority, status, submitted_at, attempts, user_id)
       VALUES ($1, $2, $3, 'PENDING', $4, 0, $5)`,
      [id, type, jobPriority, submittedAt, user_id || null]
    );

    if (type === 'QUEUE') {
      // Push the job onto Redis immediately. jobId is set to the DB row id
      // so the worker can correlate the Redis job back to the jobs table.
      // Lower priority number == processed first in BullMQ, which matches
      // the spec's "1 (Highest) to 10 (Lowest)" convention.
      await exportQueue.add(
        'export-job',
        { jobId: id, userId: user_id || null },
        {
          jobId: id,
          priority: jobPriority,
          attempts: 3,
          backoff: {
            type: 'exponential',
            delay: 5000, // 5s, 10s, 20s with BullMQ's exponential backoff
          },
          removeOnComplete: { count: 1000 },
          removeOnFail: { count: 1000 },
        }
      );
    }

    return res.status(201).json({ job_id: id, status: 'PENDING', type });
  } catch (err) {
    console.error('[api] POST /api/export failed:', err);
    return res.status(500).json({ error: 'internal_error', message: err.message });
  }
});

// ---------------------------------------------------------------------------
// Helper endpoints (useful for verification / the benchmarking script)
// ---------------------------------------------------------------------------

// Fetch a single job by id.
app.get('/api/jobs/:id', async (req, res) => {
  try {
    const { rows } = await db.query('SELECT * FROM jobs WHERE id = $1', [req.params.id]);
    if (!rows[0]) return res.status(404).json({ error: 'not_found' });
    return res.json(rows[0]);
  } catch (err) {
    console.error('[api] GET /api/jobs/:id failed:', err);
    return res.status(500).json({ error: 'internal_error' });
  }
});

// List jobs, optionally filtered by type and/or status.
app.get('/api/jobs', async (req, res) => {
  try {
    const { type, status, limit } = req.query;
    const clauses = [];
    const params = [];

    if (type) {
      params.push(type);
      clauses.push(`type = $${params.length}`);
    }
    if (status) {
      params.push(status);
      clauses.push(`status = $${params.length}`);
    }

    const where = clauses.length ? `WHERE ${clauses.join(' AND ')}` : '';
    params.push(Math.min(parseInt(limit, 10) || 100, 1000));

    const { rows } = await db.query(
      `SELECT * FROM jobs ${where} ORDER BY submitted_at DESC LIMIT $${params.length}`,
      params
    );
    return res.json(rows);
  } catch (err) {
    console.error('[api] GET /api/jobs failed:', err);
    return res.status(500).json({ error: 'internal_error' });
  }
});

// Aggregate stats per pathway - convenient for manual inspection.
app.get('/api/stats', async (req, res) => {
  try {
    const { rows } = await db.query(`
      SELECT
        type,
        status,
        COUNT(*) AS count,
        AVG(CASE WHEN started_at IS NOT NULL THEN started_at - submitted_at END) AS avg_time_to_start_ms
      FROM jobs
      GROUP BY type, status
      ORDER BY type, status
    `);
    return res.json(rows);
  } catch (err) {
    console.error('[api] GET /api/stats failed:', err);
    return res.status(500).json({ error: 'internal_error' });
  }
});

// Execution log lookup - used to verify no double-processing under
// PostgreSQL advisory locks (Requirement 6).
app.get('/api/execution-logs', async (req, res) => {
  try {
    const { job_id } = req.query;
    if (job_id) {
      const { rows } = await db.query(
        'SELECT * FROM execution_logs WHERE job_id = $1 ORDER BY executed_at ASC',
        [job_id]
      );
      return res.json(rows);
    }
    const { rows } = await db.query(
      `SELECT job_id, COUNT(*) AS execution_count
       FROM execution_logs
       GROUP BY job_id
       ORDER BY execution_count DESC, job_id ASC
       LIMIT 200`
    );
    return res.json(rows);
  } catch (err) {
    console.error('[api] GET /api/execution-logs failed:', err);
    return res.status(500).json({ error: 'internal_error' });
  }
});

app.listen(config.apiPort, () => {
  console.log(`[api] Listening on port ${config.apiPort}`);
  console.log(`[api] BullBoard dashboard available at /admin/queues`);
});

module.exports = app;
