/**
 * Benchmarking Engine (Phase 5 / Requirement 7)
 * ----------------------------------------------
 * 1. Submits NUM_JOBS (default 100) jobs to the CRON pathway via
 *    POST /api/export and waits for each to complete, measuring
 *    time_to_start = started_at - submitted_at for every job.
 * 2. Does the same for the QUEUE pathway.
 * 3. Computes average and p95 latency (plus a simple throughput figure) for
 *    both pathways and writes the result to:
 *      - output/benchmarking.json   (required file path per the spec)
 *      - benchmarking/results.json  (per submission instructions)
 *
 * Environment variables:
 *   API_URL           Base URL of the API (default http://localhost:3000)
 *   DATABASE_URL      Postgres connection string used to read job timestamps
 *   NUM_JOBS          Jobs to submit per pathway (default 100)
 *   POLL_INTERVAL_MS  How often to poll the DB for completion (default 1000)
 *   MAX_WAIT_MS       Max time to wait for a batch to finish (default 1h)
 *
 * NOTE: With the default CRON_INTERVAL_MS=10000 and 2-10s of simulated work
 * per job, processing 100 CRON jobs sequentially can take a long time
 * (on the order of tens of minutes). For a quick smoke test, run with a
 * smaller NUM_JOBS, e.g.:
 *
 *   NUM_JOBS=5 npm run benchmark
 */

const fs = require('fs');
const path = require('path');
const { Pool } = require('pg');

const API_URL = process.env.API_URL || 'http://localhost:3000';
const DATABASE_URL = process.env.DATABASE_URL || 'postgres://postgres:postgres@localhost:5432/jobsdb';
const NUM_JOBS = parseInt(process.env.NUM_JOBS || '100', 10);
const POLL_INTERVAL_MS = parseInt(process.env.POLL_INTERVAL_MS || '1000', 10);
const MAX_WAIT_MS = parseInt(process.env.MAX_WAIT_MS || String(60 * 60 * 1000), 10);

const pool = new Pool({ connectionString: DATABASE_URL });

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function percentile(values, p) {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const idx = Math.ceil((p / 100) * sorted.length) - 1;
  return sorted[Math.max(0, Math.min(sorted.length - 1, idx))];
}

async function submitJobs(type, count) {
  const ids = [];
  for (let i = 0; i < count; i++) {
    const res = await fetch(`${API_URL}/api/export`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ type, priority: 10, user_id: `bench-${type.toLowerCase()}` }),
    });
    if (!res.ok) {
      const text = await res.text();
      throw new Error(`Failed to submit ${type} job #${i}: HTTP ${res.status} ${text}`);
    }
    const data = await res.json();
    ids.push(data.job_id);
  }
  return ids;
}

async function waitForCompletion(ids) {
  const start = Date.now();
  const pending = new Set(ids);
  const results = new Map();

  while (pending.size > 0) {
    if (Date.now() - start > MAX_WAIT_MS) {
      console.warn(`[benchmark] Timed out waiting for ${pending.size} job(s) to finish.`);
      break;
    }

    const { rows } = await pool.query(
      `SELECT id, submitted_at, started_at, completed_at, status
         FROM jobs
        WHERE id = ANY($1::uuid[])`,
      [Array.from(pending)]
    );

    for (const row of rows) {
      if (row.status === 'DONE' || row.status === 'FAILED') {
        results.set(row.id, row);
        pending.delete(row.id);
      }
    }

    if (pending.size > 0) {
      await sleep(POLL_INTERVAL_MS);
    }
  }

  return results;
}

async function runBenchmark(type, count) {
  console.log(`[benchmark] Submitting ${count} ${type} jobs...`);
  const submitStart = Date.now();
  const ids = await submitJobs(type, count);
  console.log(`[benchmark] Submitted ${ids.length} ${type} jobs. Waiting for completion...`);

  const results = await waitForCompletion(ids);
  const elapsedMs = Date.now() - submitStart;

  const latencies = [];
  let completedCount = 0;

  for (const id of ids) {
    const row = results.get(id);
    if (row && row.started_at !== null && row.started_at !== undefined) {
      latencies.push(Number(row.started_at) - Number(row.submitted_at));
    }
    if (row && row.status === 'DONE') {
      completedCount += 1;
    }
  }

  const avg = latencies.length ? latencies.reduce((a, b) => a + b, 0) / latencies.length : 0;
  const p95 = percentile(latencies, 95);
  const elapsedMin = elapsedMs / 60000;
  const throughput = elapsedMin > 0 ? completedCount / elapsedMin : 0;

  console.log(
    `[benchmark] ${type}: completed=${completedCount}/${count} avg=${avg.toFixed(2)}ms ` +
    `p95=${p95.toFixed(2)}ms throughput=${throughput.toFixed(2)} jobs/min`
  );

  return {
    avg_latency_ms: Number(avg.toFixed(2)),
    p95_latency_ms: Number(p95.toFixed(2)),
    total_throughput_jobs_per_min: Number(throughput.toFixed(2)),
  };
}

async function main() {
  console.log(`[benchmark] API_URL=${API_URL} NUM_JOBS=${NUM_JOBS}`);

  const cronStats = await runBenchmark('CRON', NUM_JOBS);
  const queueStats = await runBenchmark('QUEUE', NUM_JOBS);

  const output = {
    cron_stats: cronStats,
    queue_stats: queueStats,
  };

  const outputDir = path.join(__dirname, '..', 'output');
  fs.mkdirSync(outputDir, { recursive: true });

  const outputPath = path.join(outputDir, 'benchmarking.json');
  fs.writeFileSync(outputPath, JSON.stringify(output, null, 2));

  const resultsPath = path.join(__dirname, 'results.json');
  fs.writeFileSync(resultsPath, JSON.stringify(output, null, 2));

  console.log(`[benchmark] Results written to ${outputPath} and ${resultsPath}`);
  console.log(JSON.stringify(output, null, 2));

  await pool.end();
}

main().catch(async (err) => {
  console.error('[benchmark] Failed:', err);
  await pool.end();
  process.exit(1);
});
