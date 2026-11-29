// audit-service — consumes ALL business events into an immutable event store + live stats
// Owns: event_store, processed_events tables.
// v2 (post-review hardening):
//   B1 — event_store insert runs in the shared dedup transaction (client passed in)
//   B3 — GET handlers survive DB errors; B8 — /health checks DB + consumer
const express = require('express');
const { createPool, waitForDb } = require('../../common/db');
const { TOPICS, createKafka, createProducer, startConsumer, ensureTopics } = require('../../common/kafka');

const NAME = 'audit-service';
const pool = createPool(NAME);
const kafka = createKafka(NAME);
const app = express();
let consumer = null; // set in main(); used by /health

async function migrate() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS event_store (
      event_id uuid PRIMARY KEY,
      topic text NOT NULL,
      event_type text NOT NULL,
      payload jsonb NOT NULL,
      consumed_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE IF NOT EXISTS processed_events (
      event_id uuid PRIMARY KEY,
      processed_at timestamptz NOT NULL DEFAULT now()
    );`);
  console.log(`[${NAME}] schema ready`);
}

app.get('/api/events', async (_req, res) => {
  try {
    const { rows } = await pool.query(
      `SELECT event_id, topic, event_type, payload, consumed_at
       FROM event_store ORDER BY consumed_at DESC LIMIT 30`);
    res.json(rows);
  } catch (e) { // B3
    console.error(`[${NAME}] GET /api/events failed: ${e.message}`);
    res.status(503).json({ error: 'database unavailable' });
  }
});

app.get('/api/stats', async (_req, res) => {
  try {
    const total = await pool.query('SELECT count(*)::int AS n FROM event_store');
    const byTopic = await pool.query(
      `SELECT topic, count(*)::int AS n FROM event_store GROUP BY topic ORDER BY n DESC`);
    const verdicts = await pool.query(
      `SELECT payload->'data'->>'verdict' AS verdict, count(*)::int AS n
       FROM event_store WHERE topic = $1 GROUP BY 1`,
      [TOPICS.fraudVerdict]);
    const reasons = await pool.query(
      `SELECT payload->'data'->>'reason' AS reason, count(*)::int AS n
       FROM event_store WHERE topic = $1 AND payload->'data'->>'verdict' = 'DECLINED'
       GROUP BY 1 ORDER BY n DESC`,
      [TOPICS.fraudVerdict]);
    const cards = await pool.query('SELECT count(*)::int AS n FROM event_store WHERE topic = $1', [TOPICS.cardBlocked]);

    const declined = (verdicts.rows.find(r => r.verdict === 'DECLINED') || { n: 0 }).n;
    const approved = (verdicts.rows.find(r => r.verdict === 'APPROVED') || { n: 0 }).n;
    res.json({
      totalEvents: total.rows[0].n,
      byTopic: byTopic.rows,
      fraudVerdicts: { approved, declined, declineRate: declined + approved ? +((declined / (declined + approved)) * 100).toFixed(1) : 0 },
      declineReasons: reasons.rows,
      cardsBlocked: cards.rows[0].n,
    });
  } catch (e) { // B3
    console.error(`[${NAME}] GET /api/stats failed: ${e.message}`);
    res.status(503).json({ error: 'database unavailable' });
  }
});

app.get('/health', async (_req, res) => { // B8
  try {
    await pool.query('SELECT 1');
    const consumerDown = consumer && consumer.health.down;
    res.json({
      service: NAME,
      status: consumerDown ? 'DEGRADED' : 'UP',
      db: 'ok',
      consumer: consumerDown ? 'down' : 'connected',
    });
  } catch (e) {
    res.status(503).json({ service: NAME, status: 'DOWN', db: 'unreachable' });
  }
});

async function main() {
  await waitForDb(pool, NAME);
  await migrate();
  await ensureTopics(kafka, [TOPICS.paymentCreated, TOPICS.fraudVerdict, TOPICS.cardBlocked, TOPICS.deadLetter]);
  const producer = await createProducer(kafka, NAME);

  // One consumer group over every business topic -> complete audit trail
  consumer = await startConsumer({
    kafka, pool, producer,
    groupId: 'audit-service',
    topics: [TOPICS.paymentCreated, TOPICS.fraudVerdict, TOPICS.cardBlocked],
    logName: NAME,
    handler: async ({ topic, evt, client }) => {
      await client.query(
        `INSERT INTO event_store (event_id, topic, event_type, payload) VALUES ($1, $2, $3, $4)`,
        [evt.eventId, topic, evt.eventType, JSON.stringify(evt)]);
      console.log(`[${NAME}] stored ${evt.eventType} (${topic})`);
    },
  });

  app.listen(3000, () => console.log(`[${NAME}] REST API on :3000`));
}

main().catch(e => { console.error(`[${NAME}] fatal:`, e); process.exit(1); });
