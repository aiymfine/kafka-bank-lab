// payment-service — public REST API + event producer (outbox pattern) + verdict/block consumer
// Owns: payments, outbox_events, processed_events, blocked_cards tables.
// v2 (post-review hardening):
//   B1 — verdict/block handlers run in the shared dedup transaction (client passed in)
//   B3 — all GET handlers survive DB errors (503 instead of process crash)
//   B6 — blocked cards are enforced at the door (422, no row written)
//   B7 — relay overlap guard + pool timeouts (common/outbox.js, common/db.js)
//   B8 — /health checks the DB and reports consumer state
//   S2/S3 — strict validation, no internal error leakage, JSON errors only
const express = require('express');
const { randomUUID } = require('crypto');
const { createPool, waitForDb } = require('../../common/db');
const { createOutboxRelay } = require('../../common/outbox');
const { TOPICS, envelope, createKafka, createProducer, startConsumer, ensureTopics } = require('../../common/kafka');

const NAME = 'payment-service';
const MAX_AMOUNT = 1000000000; // 1e9 KZT business ceiling
const pool = createPool(NAME);
const kafka = createKafka(NAME);
const app = express();
app.use(express.json({ limit: '100kb' })); // explicit body cap
let consumer = null; // set in main(); used by /health

async function migrate() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS payments (
      id uuid PRIMARY KEY,
      card_id text NOT NULL,
      merchant text NOT NULL,
      amount numeric NOT NULL,
      country text NOT NULL DEFAULT 'KZ',
      currency text NOT NULL DEFAULT 'KZT',
      status text NOT NULL DEFAULT 'PENDING',   -- PENDING -> COMPLETED / DECLINED
      decline_reason text,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now()
    );
    -- Transactional outbox: business row + event row commit together (no dual-write problem)
    CREATE TABLE IF NOT EXISTS outbox_events (
      id uuid PRIMARY KEY,
      topic text NOT NULL,
      key text NOT NULL,
      payload jsonb NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      published_at timestamptz
    );
    CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL;
    CREATE TABLE IF NOT EXISTS processed_events (
      event_id uuid PRIMARY KEY,
      processed_at timestamptz NOT NULL DEFAULT now()
    );
    -- B6: local view of blocked cards, fed by cards.card-blocked events
    CREATE TABLE IF NOT EXISTS blocked_cards (
      card_id text PRIMARY KEY,
      reason text,
      blocked_at timestamptz NOT NULL DEFAULT now()
    );`);
  console.log(`[${NAME}] schema ready`);
}

// POST /api/payments — the ONLY public write endpoint of the platform.
// Writes payment + outbox event in ONE transaction, then 202 Accepted.
app.post('/api/payments', async (req, res) => {
  const { cardId, merchant, amount, country } = req.body || {};
  const problems = [];
  if (typeof cardId !== 'string' || !cardId.trim() || cardId.length > 64)
    problems.push('cardId is required (string, 1-64 chars)');
  if (typeof merchant !== 'string' || !merchant.trim() || merchant.length > 128)
    problems.push('merchant is required (string, 1-128 chars)');
  if (typeof cardId === 'string' && /[\x00-\x1f\x7f]/.test(cardId))
    problems.push('cardId must not contain control characters');
  if (typeof merchant === 'string' && /[\x00-\x1f\x7f]/.test(merchant))
    problems.push('merchant must not contain control characters');
  if (typeof amount !== 'number' || !Number.isFinite(amount) || amount <= 0 || amount > MAX_AMOUNT)
    problems.push(`amount must be a positive number (max ${MAX_AMOUNT})`);
  if (country !== undefined && (typeof country !== 'string' || !/^[A-Za-z]{2}$/.test(country)))
    problems.push('country must be 2 letters (e.g. KZ, RU, US)');
  if (problems.length) return res.status(400).json({ error: 'validation failed', problems });

  const ctry = (typeof country === 'string' ? country : 'KZ').toUpperCase();
  const card = cardId.trim();
  const merch = merchant.trim();
  const paymentId = randomUUID();
  const evt = envelope('PaymentCreated', {
    paymentId, cardId: card, merchant: merch, amount, country: ctry, currency: 'KZT',
  });

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    // B6: a blocked card is rejected before any row is written
    const blocked = await client.query('SELECT reason FROM blocked_cards WHERE card_id = $1', [card]);
    if (blocked.rowCount) {
      await client.query('ROLLBACK');
      return res.status(422).json({ error: 'card is blocked', cardId: card, hint: 'payments are rejected while the card is blocked' });
    }
    await client.query(
      `INSERT INTO payments (id, card_id, merchant, amount, country, status)
       VALUES ($1, $2, $3, $4, $5, 'PENDING')`,
      [paymentId, card, merch, amount, ctry]);
    await client.query(
      `INSERT INTO outbox_events (id, topic, key, payload) VALUES ($1, $2, $3, $4)`,
      [evt.eventId, TOPICS.paymentCreated, card, JSON.stringify(evt)]);
    await client.query('COMMIT');
    console.log(`[${NAME}] payment ${paymentId} accepted (card ${card}, ${amount} KZT, ${ctry})`);
    res.status(202).json({
      paymentId, status: 'PENDING',
      hint: 'payment accepted; fraud verdict arrives asynchronously via Kafka',
    });
  } catch (e) {
    await client.query('ROLLBACK').catch(() => {});
    console.error(`[${NAME}] insert failed: ${e.message}`); // S2: details stay server-side
    res.status(500).json({ error: 'internal error' });
  } finally {
    client.release();
  }
});

app.get('/api/payments', async (_req, res) => {
  try {
    const { rows } = await pool.query('SELECT * FROM payments ORDER BY created_at DESC LIMIT 100');
    res.json(rows);
  } catch (e) { // B3: no unhandled rejection, no process crash
    console.error(`[${NAME}] GET /api/payments failed: ${e.message}`);
    res.status(503).json({ error: 'database unavailable' });
  }
});

app.get('/api/outbox', async (_req, res) => {
  try {
    const { rows } = await pool.query(
      `SELECT id, topic, payload->>'eventType' AS event_type, created_at, published_at
       FROM outbox_events ORDER BY created_at DESC LIMIT 50`);
    res.json(rows);
  } catch (e) {
    console.error(`[${NAME}] GET /api/outbox failed: ${e.message}`);
    res.status(503).json({ error: 'database unavailable' });
  }
});

// B8: health reflects the DB and the consumer, not a hardcoded string
app.get('/health', async (_req, res) => {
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

// S2: JSON errors for body-parser problems (malformed JSON / oversized body),
// and a generic 500 for anything else — no stack traces or pg internals to clients.
app.use((err, _req, res, _next) => {
  if (err && err.type === 'entity.parse.failed') return res.status(400).json({ error: 'invalid JSON body' });
  if (err && err.type === 'entity.too.large') return res.status(413).json({ error: 'request body too large' });
  console.error(`[${NAME}] http error: ${err.message}`);
  res.status(500).json({ error: 'internal error' });
});

async function main() {
  await waitForDb(pool, NAME);
  await migrate();
  await ensureTopics(kafka, [TOPICS.paymentCreated, TOPICS.fraudVerdict, TOPICS.cardBlocked, TOPICS.deadLetter]);
  const producer = await createProducer(kafka, NAME);

  consumer = await startConsumer({
    kafka, pool, producer,
    groupId: 'payment-service',
    topics: [TOPICS.fraudVerdict, TOPICS.cardBlocked],
    logName: NAME,
    handler: async ({ topic, evt, client }) => {
      // B6: remember blocked cards so new payments are rejected at the door
      if (topic === TOPICS.cardBlocked) {
        const d = evt.data;
        await client.query(
          `INSERT INTO blocked_cards (card_id, reason) VALUES ($1, $2) ON CONFLICT (card_id) DO NOTHING`,
          [d.cardId, d.reason || null]);
        console.log(`[${NAME}] card ${d.cardId} recorded as blocked — future payments will be rejected`);
        return;
      }
      // fraud verdict -> finalize the payment status
      const d = evt.data;
      const status = d.verdict === 'APPROVED' ? 'COMPLETED' : 'DECLINED';
      const { rowCount } = await client.query(
        `UPDATE payments SET status = $1, decline_reason = $2, updated_at = now() WHERE id = $3`,
        [status, d.reason || null, d.paymentId]);
      if (rowCount) console.log(`[${NAME}] payment ${d.paymentId} -> ${status}${d.reason ? ' (' + d.reason + ')' : ''}`);
    },
  });

  // B7: shared relay with overlap guard (replaces the local relayOutbox)
  createOutboxRelay(pool, producer, { logName: NAME });

  app.listen(3000, () => console.log(`[${NAME}] REST API on :3000`));
}

main().catch(e => { console.error(`[${NAME}] fatal:`, e); process.exit(1); });
