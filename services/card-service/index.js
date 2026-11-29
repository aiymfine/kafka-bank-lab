// card-service — consumes fraud verdicts, blocks cards on velocity fraud, produces card.blocked
// Owns: cards, outbox_events, processed_events tables.
// v2 (post-review hardening):
//   B1 — block + outbox row commit in ONE transaction (client passed to the handler)
//   B2 — CardBlocked is published via the transactional outbox, not dual-written
//   B3 — GET handlers survive DB errors; B8 — /health checks DB + consumer
//   E4 — "already blocked" and "unknown card" are distinct log lines now
const express = require('express');
const { createPool, waitForDb } = require('../../common/db');
const { createOutboxRelay } = require('../../common/outbox');
const { TOPICS, envelope, createKafka, createProducer, startConsumer, ensureTopics } = require('../../common/kafka');

const NAME = 'card-service';
const pool = createPool(NAME);
const kafka = createKafka(NAME);
const app = express();
let consumer = null; // set in main(); used by /health

async function migrate() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS cards (
      card_id text PRIMARY KEY,
      masked_number text NOT NULL,
      owner_name text NOT NULL,
      status text NOT NULL DEFAULT 'ACTIVE',   -- ACTIVE / BLOCKED
      blocked_reason text,
      updated_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE IF NOT EXISTS processed_events (
      event_id uuid PRIMARY KEY,
      processed_at timestamptz NOT NULL DEFAULT now()
    );
    -- B2: CardBlocked goes through the outbox (same transaction as the block itself)
    CREATE TABLE IF NOT EXISTS outbox_events (
      id uuid PRIMARY KEY,
      topic text NOT NULL,
      key text NOT NULL,
      payload jsonb NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      published_at timestamptz
    );
    CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL;`);
  // Demo seed data (idempotent)
  await pool.query(`
    INSERT INTO cards (card_id, masked_number, owner_name) VALUES
      ('card-001', '4400 **** **** 4242', 'Aida Serik'),
      ('card-002', '5299 **** **** 1881', 'Dias Omarov'),
      ('card-003', '4400 **** **** 0234', 'Mei Alpys')
    ON CONFLICT (card_id) DO NOTHING;`);
  console.log(`[${NAME}] schema ready (cards seeded)`);
}

app.get('/api/cards', async (_req, res) => {
  try {
    const { rows } = await pool.query('SELECT * FROM cards ORDER BY card_id');
    res.json(rows);
  } catch (e) { // B3
    console.error(`[${NAME}] GET /api/cards failed: ${e.message}`);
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
  await ensureTopics(kafka, [TOPICS.cardBlocked, TOPICS.fraudVerdict, TOPICS.deadLetter]);
  const producer = await createProducer(kafka, NAME);

  consumer = await startConsumer({
    kafka, pool, producer,
    groupId: 'card-service',
    topics: [TOPICS.fraudVerdict],
    logName: NAME,
    handler: async ({ evt, client }) => {
      const d = evt.data;

      // Business decision: velocity fraud looks like a stolen card -> block it.
      // Other declines (amount, night, foreign) keep the card active.
      if (d.verdict !== 'DECLINED' || d.reason !== 'velocity') {
        console.log(`[${NAME}] verdict for card ${d.cardId}: ${d.verdict} (${d.reason || 'ok'}) — no action`);
        return;
      }

      const { rows } = await client.query(
        `UPDATE cards SET status = 'BLOCKED', blocked_reason = $1, updated_at = now()
         WHERE card_id = $2 AND status = 'ACTIVE' RETURNING card_id, masked_number, owner_name`,
        [d.rule, d.cardId]);

      if (!rows.length) {
        // E4: distinguish a genuine idempotent skip from an unknown card
        const existing = await client.query('SELECT status FROM cards WHERE card_id = $1', [d.cardId]);
        if (existing.rowCount) console.log(`[${NAME}] card ${d.cardId} already blocked — idempotent skip, no new event`);
        else console.log(`[${NAME}] unknown card ${d.cardId} — no-op`);
        return;
      }

      // B2: the CardBlocked event commits in the SAME transaction as the block itself
      const out = envelope('CardBlocked', {
        cardId: d.cardId,
        maskedNumber: rows[0].masked_number,
        ownerName: rows[0].owner_name,
        reason: d.rule,
        blockedAt: new Date().toISOString(),
      });
      await client.query(
        `INSERT INTO outbox_events (id, topic, key, payload) VALUES ($1, $2, $3, $4)`,
        [out.eventId, TOPICS.cardBlocked, d.cardId, JSON.stringify(out)]);
      console.log(`[${NAME}] CARD BLOCKED: ${d.cardId} (${rows[0].masked_number}, ${rows[0].owner_name})`);
    },
  });

  // B2/B7: shared relay with overlap guard publishes committed CardBlocked events
  createOutboxRelay(pool, producer, { logName: NAME });

  app.listen(3000, () => console.log(`[${NAME}] REST API on :3000`));
}

main().catch(e => { console.error(`[${NAME}] fatal:`, e); process.exit(1); });
