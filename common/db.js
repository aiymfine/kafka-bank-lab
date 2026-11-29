// common/db.js — per-service Postgres pool with connect retry
const { Pool } = require('pg');

function createPool(logName) {
  const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    max: 5,
    // B7: fail fast instead of queueing forever when the pool is exhausted
    connectionTimeoutMillis: 5000,
    idleTimeoutMillis: 30000,
    statement_timeout: 10000, // per-query guard (ms)
  });
  pool.on('error', (err) => console.error(`[${logName}] idle pool error`, err.message));
  return pool;
}

// Retry a query until DB is ready (used at startup for migrations)
async function waitForDb(pool, logName, attempts = 30) {
  for (let i = 1; i <= attempts; i++) {
    try {
      await pool.query('SELECT 1');
      return;
    } catch (e) {
      console.log(`[${logName}] waiting for database (${i}/${attempts})...`);
      await new Promise(r => setTimeout(r, 2000));
    }
  }
  throw new Error('database is not reachable');
}

module.exports = { createPool, waitForDb };
