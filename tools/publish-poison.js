// tools/publish-poison.js — sends a deliberately broken message to payments.payment-created.
// fraud-service cannot parse it -> the message is routed to the dead-letter topic instead of
// crashing the consumer. Demo: watch kafka-ui (http://localhost:8090) topic "dead-letter".
const { createKafka } = require('../common/kafka');
const { TOPICS } = require('../common/kafka');

async function main() {
  const kafka = createKafka('poison-producer');
  const producer = kafka.producer();
  await producer.connect();
  await producer.send({
    topic: TOPICS.paymentCreated,
    messages: [
      { key: 'card-001', value: 'THIS IS NOT JSON {{{ BROKEN PAYLOAD FOR THE DLQ DEMO' },
      { key: 'card-001', value: JSON.stringify({ eventId: 'no-type', broken: 'this envelope has no data field' }) },
    ],
  });
  console.log('poison messages sent to', TOPICS.paymentCreated);
  console.log('expect: fraud-service routes both to', TOPICS.deadLetter, '(check kafka-ui)');
  await producer.disconnect();
}

main().catch(e => { console.error(e); process.exit(1); });
