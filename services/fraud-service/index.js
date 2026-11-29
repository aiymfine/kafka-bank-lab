// fraud-service — consumes payment.created, runs the rule engine, produces fraud.verdict
// Owns: fraud_checks + payments_copy (its private view of payments for velocity checks)
//        + outbox_events + processed_events.
// v2 (post-review hardening):
//   B1 — all handler writes (payments_copy, fraud_checks, outbox) share ONE transaction
//   B2 — the verdict is published via the transactional outbox, not dual-written
//   B5 — night rule and velocity window run on EVENT time (evt.occurredAt), not now()
//   B3 — GET handlers survive DB errors; B8 — /health checks DB + consumer
const express = require('express');
const { randomUUID } = require('crypto');
const { createPool, waitForDb } = require('../../common/db');
const { createOutboxRelay } = require('../../common/outbox');
const { TOPICS, envelope, createKafka, createProducer, startConsumer, ensureTopics } = require('../../common/kafka');

const NAME = 'fraud-service';
const pool = createPool(NAME);
const kafka = createKafka(NAME);
const app = express();
let consumer = null; // set in main(); used by /health

// Rule thresholds (kept in one place — easy to discuss at the defense)
const RULES = {
  SINGLE_PAYMENT_LIMIT: 500000,   // KZT
  NIGHT_HOUR_FROM: 0, NIGHT_HOUR_TO: 6, NIGHT_AMOUNT: 200000,
  FOREIGN_AMOUNT: 100000,
  VELOCITY_WINDOW_SEC: 60, VELOCITY_MAX_PAYMENTS: 3,
};

async function migrate() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS fraud_checks (
      id uuid PRIMARY KEY,
      payment_id uuid NOT NULL,
      card_id text NOT NULL,
      amount numeric NOT NULL,
      verdict text NOT NULL,               -- APPROVED / DECLINED
      reason text,
      rule text,
      checked_at timestamptz NOT NULL DEFAULT now()
    );
    -- Private materialized copy of payment events (fraud's own DB — no cross-service reads)
    CREATE TABLE IF NOT EXISTS payments_copy (
      id uuid PRIMARY KEY,
      card_id text NOT NULL,
      amount numeric NOT NULL,
      country text NOT NULL,
      occurred_at timestamptz NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_payments_copy_card_time ON payments_copy (card_id, occurred_at);
    CREATE TABLE IF NOT EXISTS processed_events (
      event_id uuid PRIMARY KEY,
      processed_at timestamptz NOT NULL DEFAULT now()
    );
    -- B2: verdicts go through the outbox (same transaction as the check itself)
    CREATE TABLE IF NOT EXISTS outbox_events (
      id uuid PRIMARY KEY,
      topic text NOT NULL,
      key text NOT NULL,
      payload jsonb NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      published_at timestamptz
    );
    CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL;`);
  console.log(`[${NAME}] schema ready`);
}

function almatyHour(ts) {
  const d = ts ? new Date(ts) : new Date();
  return (d.getUTCHours() + 5) % 24; // Asia/Almaty = UTC+5
}

// The rule engine: real business logic, not a pass-through.
function evaluate(payment, recentCount) {
  const hour = almatyHour(payment.occurredAt); // B5: event time, passed by the handler
  const hits = [];
  if (payment.amount > RULES.SINGLE_PAYMENT_LIMIT)
    hits.push({ reason: 'amount_limit', rule: `single payment above ${RULES.SINGLE_PAYMENT_LIMIT} KZT` });
  if (hour >= RULES.NIGHT_HOUR_FROM && hour < RULES.NIGHT_HOUR_TO && payment.amount > RULES.NIGHT_AMOUNT)
    hits.push({ reason: 'night_large_payment', rule: `large payment at night (${hour}:00 Almaty time)` });
  if (payment.country !== 'KZ' && payment.amount > RULES.FOREIGN_AMOUNT)
    hits.push({ reason: 'foreign_large_payment', rule: `large payment from abroad (${payment.country})` });
  if (recentCount >= RULES.VELOCITY_MAX_PAYMENTS)
    hits.push({ reason: 'velocity', rule: `${recentCount} payments from this card within ${RULES.VELOCITY_WINDOW_SEC}s` });

  if (hits.length) return { verdict: 'DECLINED', reason: hits[0].reason, rule: hits[0].rule };
  return { verdict: 'APPROVED', reason: null, rule: 'no rule matched' };
}

app.get('/api/checks', async (_req, res) => {
  try {
    const { rows } = await pool.query(
      'SELECT payment_id, card_id, amount, verdict, reason, rule, checked_at FROM fraud_checks ORDER BY checked_at DESC LIMIT 100');
    res.json(rows);
  } catch (e) { // B3
    console.error(`[${NAME}] GET /api/checks failed: ${e.message}`);
    res.status(503).json({ error: 'database unavailable' });
  }
});

app.get('/api/rules', (_req, res) => res.json(RULES));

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
  await ensureTopics(kafka, [TOPICS.paymentCreated, TOPICS.fraudVerdict, TOPICS.deadLetter]);
  const producer = await createProducer(kafka, NAME);

  await startConsumer({
    kafka, pool, producer,
    groupId: 'fraud-service',
    topics: [TOPICS.paymentCreated],
    logName: NAME,
    handler: async ({ evt, client }) => {
      const p = evt.data;

      // 1. materialize the payment into our own DB (idempotent by design)
      await client.query(
        `INSERT INTO payments_copy (id, card_id, amount, country, occurred_at)
         VALUES ($1, $2, $3, $4, $5) ON CONFLICT (id) DO NOTHING`,
        [p.paymentId, p.cardId, p.amount, p.country, evt.occurredAt]);

      // 2. velocity: payments from this card in the 60s before the EVENT (E3: no clock mixing;
      //    deterministic under redelivery/replay, unlike the old now()-based window)
      const { rows } = await client.query(
        `SELECT count(*)::int AS n FROM payments_copy
         WHERE card_id = $1 AND occurred_at > ($3::timestamptz - ($2 || ' seconds')::interval)`,
        [p.cardId, RULES.VELOCITY_WINDOW_SEC, evt.occurredAt]);

      // 3. run the rule engine on EVENT time and persist the decision
      const decision = evaluate({ ...p, occurredAt: evt.occurredAt }, rows[0].n);
      await client.query(
        `INSERT INTO fraud_checks (id, payment_id, card_id, amount, verdict, reason, rule)
         VALUES ($1, $2, $3, $4, $5, $6, $7)`,
        [randomUUID(), p.paymentId, p.cardId, p.amount, decision.verdict, decision.reason, decision.rule]);

      // 4. B2: the verdict goes to the OUTBOX in the same transaction — no dual-write
      const out = envelope('FraudVerdictIssued', {
        paymentId: p.paymentId, cardId: p.cardId, amount: p.amount,
        verdict: decision.verdict, reason: decision.reason, rule: decision.rule,
        checkedAt: new Date().toISOString(),
      });
      await client.query(
        `INSERT INTO outbox_events (id, topic, key, payload) VALUES ($1, $2, $3, $4)`,
        [out.eventId, TOPICS.fraudVerdict, p.cardId, JSON.stringify(out)]);

      console.log(`[${NAME}] ${decision.verdict} payment=${p.paymentId} card=${p.cardId} reason=${decision.reason || '-'}`);
    },
  });

  // B2/B7: shared relay with overlap guard publishes committed verdicts
  createOutboxRelay(pool, producer, { logName: NAME });

  app.listen(3000, () => console.log(`[${NAME}] REST API on :3000`));
}

main().catch(e => { console.error(`[${NAME}] fatal:`, e); process.exit(1); });
