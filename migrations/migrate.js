/**
 * Runs migrations/init.sql against the configured DATABASE_URL.
 *
 * This is executed automatically on container startup (see
 * docker-compose.yml -> api service command) to satisfy the "Automatic
 * database migration/seeding on startup" requirement. It is idempotent and
 * safe to run multiple times.
 */
const fs = require('fs');
const path = require('path');
const pool = require('../src/db');

async function waitForDb(retries = 30, delayMs = 2000) {
  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      await pool.query('SELECT 1');
      return;
    } catch (err) {
      console.log(
        `[migrate] Database not ready (attempt ${attempt}/${retries}): ${err.message}`
      );
      await new Promise((r) => setTimeout(r, delayMs));
    }
  }
  throw new Error('Database did not become ready in time');
}

async function migrate() {
  await waitForDb();

  const sqlPath = path.join(__dirname, 'init.sql');
  const sql = fs.readFileSync(sqlPath, 'utf-8');

  console.log('[migrate] Applying schema from init.sql ...');
  await pool.query(sql);
  console.log('[migrate] Migration complete.');
}

migrate()
  .then(async () => {
    await pool.end();
    process.exit(0);
  })
  .catch(async (err) => {
    console.error('[migrate] Migration failed:', err);
    await pool.end();
    process.exit(1);
  });
