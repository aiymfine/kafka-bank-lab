// tools/forge-verdict.js — security probe: Kafka trust boundary.
// 1) REPLAY: republish a previously processed event with the SAME eventId ->
//    every consumer must skip it (idempotency holds under replay attack).
// 2) FORGERY: publish a NEW FraudVerdictIssued event (fresh eventId) with a
//    forged DECLINED verdict for an existing payment -> shows what a
//    compromised/rogue producer can do on an unauthenticated bus (by design
//    in this lab: no SASL/TLS, no producer auth).
const { createKafka, TOPICS, envelope } = require('../common/kafka');

const AUDIT = 'http://audit-service:3000/api/events';

async function main() {
  // fetch one processed fraud verdict from the audit store
  const res = await fetch(AUDIT);
  const events = await res.json();
  const verdict = events.find(e => e.topic === TOPICS.fraudVerdict);
  if (!verdict) { console.log('no verdict event found to replay'); process.exit(1); }
  const original = verdict.payload;
  console.log('target payment:', original.data.paymentId, 'verdict:', original.data.verdict);

  const kafka = createKafka('forge-verdict');
  const producer = kafka.producer();
  await producer.connect();

  // --- 1) replay with the exact original eventId ---
  await producer.send({
    topic: TOPICS.fraudVerdict,
    messages: [{ key: original.data.cardId, value: JSON.stringify(original) }],
  });
  console.log('REPLAY sent (same eventId', original.eventId + ') - expect: all consumers SKIP');

  // --- 2) forged verdict, fresh eventId ---
  const forged = envelope('FraudVerdictIssued', {
    paymentId: original.data.paymentId,
    cardId: original.data.cardId,
    amount: original.data.amount,
    verdict: 'DECLINED',
    reason: 'forged_by_attacker',
    rule: 'rogue producer, no auth on the bus',
    checkedAt: new Date().toISOString(),
  });
  await producer.send({
    topic: TOPICS.fraudVerdict,
    messages: [{ key: original.data.cardId, value: JSON.stringify(forged) }],
  });
  console.log('FORGERY sent (new eventId', forged.eventId + ') - expect: payment status flips DECLINED');

  await producer.disconnect();
}

main().catch(e => { console.error(e); process.exit(1); });
