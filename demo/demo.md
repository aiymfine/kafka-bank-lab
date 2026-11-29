# 🏦 Kafka Bank Platform — Demo Script (defense walkthrough)

Stack: 5 microservices (Node.js + kafkajs), 5 PostgreSQL databases, Apache Kafka 3.7 (KRaft),
Kafka UI. Runs inside WSL Docker Engine; `START_LAB.bat` boots everything and bridges ports to
Windows localhost.

- Payment API:      http://localhost:8001  (POST /api/payments)
- Fraud rules:      http://localhost:8002  (GET /api/rules, GET /api/checks)
- Cards:            http://localhost:8003  (GET /api/cards)
- Notifications:    http://localhost:8004  (GET /api/notifications)
- Audit + stats:    http://localhost:8005  (GET /api/stats, GET /api/events)
- Kafka UI:         http://localhost:8090  (cluster: bank-68733)

One-command scenarios: `powershell -File demo\run-demo.ps1 all`

## Scenario 1 — happy path (1 min)
```powershell
powershell -File demo\run-demo.ps1 1
```
POST 15 000 KZT from card-001 → `202 Accepted / PENDING` → (async through Kafka) →
payment `COMPLETED` → PUSH notification "Payment approved".
In Kafka UI show topic `payments.payment-created`: the message envelope
(`eventId`, `eventType`, `occurredAt`, `version`, `data`), then `fraud.verdict-issued`
with the APPROVED verdict.

## Scenario 2 — fraud rules (2 min)
```powershell
powershell -File demo\run-demo.ps1 2
```
- 750 000 KZT → `DECLINED: amount_limit` (single payment above 500 000 KZT)
- 250 000 KZT from `CN` → `DECLINED: foreign_large_payment`
SMS notifications "Payment declined" for both. Show /api/checks — every check stores
verdict, reason AND the human-readable rule that fired.

## Scenario 3 — velocity → card blocking (the star, 2 min)
```powershell
powershell -File demo\run-demo.ps1 3
```
4 rapid payments from card-003 (2s apart): payments 1–2 approved; the 3rd already sees
"3 payments from this card within 60s" → `DECLINED: velocity` → **card-service blocks the
card** → `cards.card-blocked` event → SMS "Your card was blocked... Call 1414".
Show: /api/cards (card-003 BLOCKED), /api/notifications, /api/stats (audit totals:
events per topic, decline rate 57%, cards blocked). Kafka UI consumer groups: all 5
groups STABLE.

## Scenario 4 — failure engineering: poison → DLQ (2 min)
```powershell
wsl -d Ubuntu-22.04 -u root -- bash /mnt/c/Users/aiymka/kafka-bank-lab/tools/demo-dlq.sh
```
Sends two garbage messages straight into `payments.payment-created` (broken JSON +
envelope without data). The fraud consumer does NOT crash: both messages are routed to
`dead-letter` with metadata (originalTopic, partition, offset, error, raw payload).
The script prints the DLQ contents and proves fraud-service is still healthy (0 errors,
health OK). In Kafka UI: topic `dead-letter` → Messages.

## Scenario 5 — idempotency under redelivery (1 min, if asked)
```powershell
wsl -d Ubuntu-22.04 -u root -- bash /mnt/c/Users/aiymka/kafka-bank-lab/tools/demo-idem.sh
```
Simulates a crash-before-offset-commit: stops fraud-service, resets its consumer group
offsets to earliest, starts it again. The service re-reads ALL 7 events — every one is
caught by the `processed_events` dedup table ("skip duplicate eventId=..."). Verdict
count and notification count are unchanged: **at-least-once delivery + idempotent
consumers = effectively-once processing.**

## Talking points (why this is not a toy)
- **Why Kafka, not REST?** Decoupling: payment-service doesn't know fraud/card/
  notification/audit exist. New consumers subscribe without touching producers. Async
  verdicts: the API returns 202 instantly, heavy logic happens downstream.
- **Transactional outbox:** payment row + event row commit in ONE Postgres transaction;
  a relay publishes to Kafka afterwards. Solves the dual-write problem (DB commit and
  Kafka send cannot be atomic together). Show /api/outbox with published_at.
- **Key-based ordering:** every message is keyed by cardId → same card always lands in
  the same partition (3 partitions per topic) → per-card ordering preserved while the
  group still parallelizes across partitions.
- **DLQ:** poison messages and handler failures are routed to a dead-letter topic with
  full context instead of crash-looping the consumer. Operator can inspect and replay.
- **Envelope:** every event carries eventId (UUID), eventType, occurredAt, version, data —
  the contract that makes idempotency and audit possible.
- **5 isolated databases:** no shared DB, no cross-service reads — each service owns its
  data and learns about the world only through events (the fraud service keeps its own
  materialized copy of payments for velocity checks).

## Requirements checklist (from the assignment)
- 4+ microservices: **5** (payment, fraud, card, notification, audit) ✅
- each with its own DB: **5 PostgreSQL instances**, fully isolated ✅
- Kafka: Apache Kafka 3.7 KRaft, 3 partitions/topic, Kafka UI ✅
- min 2 producers / 3 consumers: **3 producers / 5 consumers** ✅
- min 2 business events: **PaymentCreated, FraudVerdictIssued, CardBlocked** + system
  topic `dead-letter` ✅
- real business logic: rule engine (limits, night hours, geography, velocity),
  automatic card blocking, notifications, immutable audit store ✅

## Scenario 6 (NEW after hardening): blocked card is enforced at the door

After Scenario 3 blocked card-003, the platform now REJECTS new payments for it (payment-service
consumes `cards.card-blocked` into its own `blocked_cards` view — event-driven, no cross-service
DB reads):

```powershell
curl.exe -s -X POST http://localhost:8001/api/payments -H "Content-Type: application/json" -d '{\"cardId\":\"card-003\",\"merchant\":\"Attempt after block\",\"amount\":100}'
```

Expected: HTTP 422 `{"error":"card is blocked","cardId":"card-003",...}` — no payment row written.
Before the hardening pass, a blocked card kept paying with APPROVED verdicts.
