// common/kafka.js — Kafka wiring shared by all services:
// envelope, topic registry, producer factory, idempotent consumer with DLQ routing.
// v2 (post-review hardening):
//   B1 — dedup row + handler now commit in ONE DB transaction (true idempotency:
//        handler failure rolls the dedup row back, so redelivery/DLQ replay retries
//        the business effect instead of silently skipping it as a "duplicate")
//   B4 — DLQ publish is retry-guarded; if Kafka is down the original error is
//        rethrown so kafkajs retries the message and the CRASH listener shows it
//   B8 — consumer exposes observable health state (CONNECT/DISCONNECT/CRASH)
//   E1 — envelope shape is validated before the dedup table is touched
const { Kafka, Partitioners } = require('kafkajs');
const { randomUUID } = require('crypto');

const TOPICS = {
  paymentCreated: 'payments.payment-created',
  fraudVerdict:   'fraud.verdict-issued',
  cardBlocked:    'cards.card-blocked',
  deadLetter:     'dead-letter',
};

// Canonical event envelope published by every producer
function envelope(eventType, data) {
  return {
    eventId: randomUUID(),
    eventType,
    occurredAt: new Date().toISOString(),
    version: 1,
    data,
  };
}

function createKafka(clientId) {
  return new Kafka({
    clientId,
    brokers: (process.env.KAFKA_BROKERS || 'kafka:9092').split(','),
    retry: { retries: 20, initialRetryTime: 500 },
  });
}

async function createProducer(kafka, logName) {
  const producer = kafka.producer({
    // murmur2 hash of the key (cardId) => stable partition => ordering per card
    createPartitioner: Partitioners.DefaultPartitioner,
  });
  // connect with retry
  for (let i = 1; i <= 30; i++) {
    try { await producer.connect(); break; }
    catch (e) {
      console.log(`[${logName}] waiting for kafka (${i}/30): ${e.message}`);
      await new Promise(r => setTimeout(r, 2000));
      if (i === 30) throw e;
    }
  }
  console.log(`[${logName}] producer connected`);
  return producer;
}

async function sendToDlq(producer, originalTopic, message, error) {
  const raw = message.value ? message.value.toString().slice(0, 2000) : null;
  await producer.send({
    topic: TOPICS.deadLetter,
    messages: [{
      key: message.key ? message.key.toString() : null,
      value: JSON.stringify({
        originalTopic,
        partition: message.partition,
        offset: message.offset,
        error: String(error && error.message ? error.message : error).slice(0, 500),
        raw,
        failedAt: new Date().toISOString(),
      }),
    }],
  });
  console.log(`[dlq] routed bad message from ${originalTopic} (offset ${message.offset}) to ${TOPICS.deadLetter}`);
}

// B4: DLQ publish with bounded retries. If Kafka itself is unreachable, rethrow the
// ORIGINAL error so kafkajs retries the message (at-least-once preserved) and the
// CRASH listener makes the failure visible in /health — no silent consumer death.
async function sendToDlqSafe(producer, originalTopic, message, error, logName) {
  const attempts = 3;
  for (let i = 1; i <= attempts; i++) {
    try { await sendToDlq(producer, originalTopic, message, error); return; }
    catch (e) {
      console.error(`[${logName}] DLQ publish failed (attempt ${i}/${attempts}): ${e.message}`);
      if (i < attempts) await new Promise(r => setTimeout(r, i * 1000));
    }
  }
  throw error;
}

// Consumer with: group id, topic list, TRANSACTIONAL idempotent dedup (B1), DLQ routing.
// The handler receives the transaction client — ALL its DB writes commit atomically
// with the dedup row. Fail -> ROLLBACK + DLQ.
async function startConsumer({ kafka, pool, producer, groupId, topics, handler, logName }) {
  const consumer = kafka.consumer({ groupId, sessionTimeout: 30000 });
  // B8: observable consumer state for /health endpoints
  consumer.health = { down: false };
  consumer.on(consumer.events.CONNECT, () => { consumer.health.down = false; });
  consumer.on(consumer.events.DISCONNECT, () => { consumer.health.down = true; });
  consumer.on(consumer.events.CRASH, ({ payload }) => {
    consumer.health.down = true;
    console.error(`[${logName}] CONSUMER CRASH: ${payload.error && payload.error.message} (restart=${payload.restart})`);
  });

  for (let i = 1; i <= 30; i++) {
    try { await consumer.connect(); break; }
    catch (e) {
      console.log(`[${logName}] consumer waiting for kafka (${i}/30): ${e.message}`);
      await new Promise(r => setTimeout(r, 2000));
      if (i === 30) throw e;
    }
  }
  for (const t of topics) {
    await consumer.subscribe({ topic: t, fromBeginning: true });
    console.log(`[${logName}] subscribed: ${t} (group ${groupId})`);
  }
  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      // E1: validate the envelope BEFORE touching the dedup table
      let evt;
      try {
        evt = JSON.parse(message.value.toString());
      } catch (e) {
        await sendToDlqSafe(producer, topic, message, e, logName); // poison message -> DLQ, system stays alive
        return;
      }
      const malformed = (why) => sendToDlqSafe(producer, topic, message, new Error(why), logName);
      if (!evt || typeof evt !== 'object' || Array.isArray(evt)) {
        await malformed('envelope must be a JSON object'); return;
      }
      if (!evt.eventId) {
        await malformed('envelope has no eventId'); return;
      }
      if (evt.occurredAt !== undefined && isNaN(new Date(evt.occurredAt).getTime())) {
        await malformed('occurredAt is not a valid timestamp'); return;
      }
      if (evt.version !== undefined && evt.version !== 1) {
        await malformed(`unsupported envelope version ${evt.version}`); return;
      }

      // B1: dedup + business writes in ONE transaction
      const client = await pool.connect();
      try {
        await client.query('BEGIN');
        const { rowCount } = await client.query(
          'INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT (event_id) DO NOTHING RETURNING event_id',
          [evt.eventId]);
        if (rowCount === 0) { // already processed -> skip
          await client.query('COMMIT');
          console.log(`[${logName}] skip duplicate eventId=${evt.eventId} on ${topic}`);
          return;
        }
        await handler({ topic, evt, raw: message, client }); // all handler writes share this tx
        await client.query('COMMIT');
      } catch (e) {
        await client.query('ROLLBACK').catch(() => {}); // dedup row rolled back too -> retry stays possible
        await sendToDlqSafe(producer, topic, message, e, logName); // handler failure -> DLQ, consumer alive
      } finally {
        client.release();
      }
    },
  });
  return consumer;
}

// Ensure topics exist with N partitions (assignment asks for real topics; partition count is a talking point)
async function ensureTopics(kafka, topics, partitions = 3) {
  const admin = kafka.admin();
  try {
    for (let i = 1; i <= 30; i++) {
      try { await admin.connect(); break; }
      catch (e) { await new Promise(r => setTimeout(r, 2000)); if (i === 30) throw e; }
    }
    const existing = new Set(await admin.listTopics());
    for (const t of topics) {
      if (existing.has(t)) continue;
      try {
        await admin.createTopics({ topics: [{ topic: t, numPartitions: partitions, replicationFactor: 1 }] });
        console.log(`[kafka] created topic ${t} (${partitions} partitions)`);
      } catch (e) {
        const msg = String((e && e.message) || e);
        // five services race to create the same topics; losing that race is fine
        if (!/already exists/i.test(msg)) throw e;
      }
    }
  } finally {
    await admin.disconnect().catch(() => {}); // C2: never leak the admin client
  }
}

module.exports = { TOPICS, envelope, createKafka, createProducer, startConsumer, ensureTopics, sendToDlq };
