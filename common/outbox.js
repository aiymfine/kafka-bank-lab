// common/outbox.js — shared transactional-outbox relay (used by payment, fraud and card
// services since the v2 hardening: every producer owns an outbox_events table now).
//
// Publishes rows committed into outbox_events and marks them published.
// At-least-once delivery (a crash after publish but before the mark => re-send),
// which is why every consumer deduplicates by eventId.
//
// B7 hardening: an in-flight guard prevents overlapping interval runs (the old code
// could pile up relays holding pool clients); FOR UPDATE SKIP LOCKED keeps any
// concurrent relays from double-publishing the same rows.
function createOutboxRelay(pool, producer, { logName, intervalMs = 500, batchSize = 20 }) {
  let running = false;

  async function tick() {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const { rows } = await client.query(
        `SELECT id, topic, key, payload FROM outbox_events
         WHERE published_at IS NULL ORDER BY created_at LIMIT $1
         FOR UPDATE SKIP LOCKED`,
        [batchSize]);
      if (rows.length === 0) { await client.query('COMMIT'); return; }
      for (const row of rows) {
        await producer.send({
          topic: row.topic,
          messages: [{ key: row.key, value: JSON.stringify(row.payload) }],
        });
        await client.query('UPDATE outbox_events SET published_at = now() WHERE id = $1', [row.id]);
        console.log(`[outbox:${logName}] published ${row.payload.eventType} (key ${row.key})`);
      }
      await client.query('COMMIT');
    } catch (e) {
      await client.query('ROLLBACK').catch(() => {});
      throw e; // logged by the interval wrapper
    } finally {
      client.release();
    }
  }

  const timer = setInterval(() => {
    if (running) return; // B7: skip this tick while a previous relay is still in flight
    running = true;
    tick()
      .catch(e => console.error(`[outbox:${logName}] relay error: ${e.message}`))
      .finally(() => { running = false; });
  }, intervalMs);

  return { stop: () => clearInterval(timer) };
}

module.exports = { createOutboxRelay };
