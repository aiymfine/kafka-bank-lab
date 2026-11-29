# 🏦 Event-Driven Bank Payment Platform with Fraud Detection

Distributed systems lab: a payments platform built as **5 microservices** communicating **only
through Apache Kafka** — each with its **own PostgreSQL database** (no shared DB), demonstrating
the transactional outbox, idempotent consumers, DLQ, and event-driven architecture.

## Architecture

```
                    ┌──────────────┐
  POST /payments    │   payment    │──┐
  ────────────────► │   service    │  │ outbox relay
  202 Accepted      │  (REST+PG)   │  ▼
                    └──────────────┘  payments.payment-created ──┬──► ┌──────────────┐
                                                                      │ fraud-service │ (rule engine)
                    ┌──────────────┐   fraud.verdict-issued ◄────── │   (PG copy)   │
                    │   payment    │◄──┤─────┬───────────────┐      └──────────────┘
                    │   service    │   │     │               │
                    └──────────────┘   │     ▼               ▼
                                  ┌─────────────┐   ┌──────────────────┐
                                  │ card-service│   │notification-svc  │
                                  │  (PG cards) │   │  (PG notifs)     │
                                  └──────┬──────┘   └──────────────────┘
                          cards.card-blocked ──► notification, audit
                    ┌──────────────┐
                    │audit-service │ ◄── ALL topics (immutable event store + stats)
                    │ (PG events)  │
                    └──────────────┘
```

| Service | Owns (own DB) | Produces | Consumes |
|---|---|---|---|
| payment-service | payments, outbox, blocked_cards | payments.payment-created | fraud.verdict-issued, cards.card-blocked |
| fraud-service | fraud_checks, payments_copy, outbox | fraud.verdict-issued | payments.payment-created |
| card-service | cards, outbox | cards.card-blocked | fraud.verdict-issued |
| notification-service | notifications | — | fraud.verdict-issued, cards.card-blocked |
| audit-service | event_store | — | all three business topics |

**Producers:** payment, fraud, card (3) · **Consumers:** payment, fraud, card, notification, audit (5)
**Business events:** PaymentCreated, FraudVerdictIssued, CardBlocked (3) · **System topic:** dead-letter

## Run

```powershell
docker compose up -d --build
# then follow demo/demo.md for the full defense walkthrough
```

## Patterns worth defending

- **Transactional outbox** — in ALL three producers (payment, fraud, card): business row +
  event row commit atomically; a shared overlap-guarded relay (`common/outbox.js`) publishes
  to Kafka afterwards (at-least-once) — no dual-write inconsistency anywhere.
- **Idempotent consumers** — the dedup row and ALL handler writes commit in ONE transaction
  (`common/kafka.js`): a handler failure rolls the dedup row back too, so redelivery or a DLQ
  replay retries the effect instead of silently skipping it as a "duplicate".
- **DLQ** — malformed messages and handler failures are routed to `dead-letter` with metadata
  (original topic, partition, offset, error) instead of crash-looping; the DLQ publish itself
  is retry-guarded, and a consumer crash surfaces in `/health` (DEGRADED).
- **Blocked cards enforced** — payment-service consumes `cards.card-blocked` into a local
  `blocked_cards` view and rejects new payments with **422** before any row is written.
- **Key-based ordering** — messages keyed by cardId → per-card ordering preserved across 3 partitions.
- **Envelope** — every event: `eventId, eventType, occurredAt, version, data`.

## Fraud rule engine

Single-payment limit · night-hour amount cap · foreign-country large payments · velocity
(N payments / 60s per card). Velocity decline → automatic card block + SMS; a blocked card
then rejects new payments at the door (422). Rules run on **event time** (`occurredAt`), so
replays are deterministic. Thresholds live in `fraud-service/index.js` (`RULES`) — one edit away.

## Security posture (lab scope)

- Strict input validation: `typeof number` amount with a 1e9 KZT business cap, string length
  caps, control characters rejected; malformed JSON → JSON 400 (never an HTML error page);
  oversized bodies → 413; internal errors logged server-side, answered generically.
- SQL is 100% parameterized (verified by an attack suite + independent line-by-line review).
- `/health` is real: DB probe + consumer state (UP / DEGRADED / DOWN) in all 5 services.
- Known lab-only tradeoffs (documented, not fixed): no auth on REST endpoints, no SASL/TLS on
  Kafka — anyone inside the Docker network can publish a forged verdict (demo:
  `tools/forge-verdict.js`), no persistent volumes, no DLQ alert consumer. Production answers
  are in `review.md`.
