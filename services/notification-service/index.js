// notification-service — consumes fraud verdicts and card blocks, writes customer notifications
// Owns: notifications, processed_events tables.
// v2 (post-review hardening):
//   B1 — notification insert runs in the shared dedup transaction (client passed in)
//   B3 — GET handler survives DB errors; B8 — /health checks DB + consumer
//   E5 — money() no longer renders "NaN KZT" on malformed amounts
const express = require('express');
const { createPool, waitForDb } = require('../../common/db');
const { TOPICS, createKafka, createProducer, startConsumer, ensureTopics } = require('../../common/kafka');

const NAME = 'notification-service';
const pool = createPool(NAME);
const kafka = createKafka(NAME);
const app = express();
let consumer = null; // set in main(); used by /health

async function migrate() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS notifications (
      id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
      event_id uuid NOT NULL,
      channel text NOT NULL,          -- SMS / PUSH
      card_id text NOT NULL,
      title text NOT NULL,
      body text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE IF NOT EXISTS processed_events (
      event_id uuid PRIMARY KEY,
      processed_at timestamptz NOT NULL DEFAULT now()
    );`);
  console.log(`[${NAME}] schema ready`);
}

app.get('/api/notifications', async (_req, res) => {
  try {
    const { rows } = await pool.query('SELECT channel, card_id, title, body, created_at FROM notifications ORDER BY created_at DESC LIMIT 100');
    res.json(rows);
  } catch (e) { // B3
    console.error(`[${NAME}] GET /api/notifications failed: ${e.message}`);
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

// E5: never render "NaN KZT" — malformed amounts degrade gracefully
const money = (n) => {
  const v = Number(n);
  return `${Number.isFinite(v) ? v.toLocaleString('ru-RU') : '?'} KZT`;
};

async function main() {
  await waitForDb(pool, NAME);
  await migrate();
  await ensureTopics(kafka, [TOPICS.fraudVerdict, TOPICS.cardBlocked, TOPICS.deadLetter]);
  const producer = await createProducer(kafka, NAME);

  // ONE consumer group subscribed to TWO topics — both get handled here
  consumer = await startConsumer({
    kafka, pool, producer,
    groupId: 'notification-service',
    topics: [TOPICS.fraudVerdict, TOPICS.cardBlocked],
    logName: NAME,
    handler: async ({ topic, evt, client }) => {
      const d = evt.data;

      if (topic === TOPICS.cardBlocked) {
        await client.query(
          `INSERT INTO notifications (event_id, channel, card_id, title, body) VALUES ($1,'SMS',$2,$3,$4)`,
          [evt.eventId, d.cardId, 'Card blocked',
           `Your card ${d.maskedNumber} was blocked: ${d.reason}. Call 1414 if it was you.`]);
        console.log(`[${NAME}] SMS -> card ${d.cardId}: CARD BLOCKED`);
        return;
      }

      if (d.verdict === 'APPROVED') {
        await client.query(
          `INSERT INTO notifications (event_id, channel, card_id, title, body) VALUES ($1,'PUSH',$2,$3,$4)`,
          [evt.eventId, d.cardId, 'Payment approved',
           `Payment of ${money(d.amount)} was completed successfully.`]);
        console.log(`[${NAME}] PUSH -> card ${d.cardId}: payment approved`);
      } else {
        await client.query(
          `INSERT INTO notifications (event_id, channel, card_id, title, body) VALUES ($1,'SMS',$2,$3,$4)`,
          [evt.eventId, d.cardId, 'Payment declined',
           `Payment of ${money(d.amount)} was declined: ${d.reason}.`]);
        console.log(`[${NAME}] SMS -> card ${d.cardId}: payment DECLINED (${d.reason})`);
      }
    },
  });

  app.listen(3000, () => console.log(`[${NAME}] REST API on :3000`));
}

main().catch(e => { console.error(`[${NAME}] fatal:`, e); process.exit(1); });
