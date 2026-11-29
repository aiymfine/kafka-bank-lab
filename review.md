# Independent Code Review — kafka-bank-lab

**Date:** 2026-11-29 · **Reviewer:** independent (code not written by reviewer) · **Scope:** all 5 services, common libs, Dockerfile, docker-compose.yml, package.json, tools/, demo scripts.

## Decision: NEEDS_WORK

The acceptance criteria are met (5 services / 5 isolated DBs / Kafka KRaft / 3 producers / 5 consumers / 3 business events / real business logic) and the happy path works end-to-end. However, four **high-severity correctness bugs** directly undermine two of the project's headline claims — "idempotent consumers" and "DLQ instead of crash loop" — in exactly the failure modes the lab is about. All fixes are small and localized; this is a near-pass, not a rewrite.

---

## 1. SECURITY (application level)

Known lab-only tradeoffs (no TLS/SASL on Kafka, unauthenticated Docker TCP) are excluded per review scope.

**S1 · medium — No authentication/authorization on any REST endpoint.**
`services/payment-service/index.js:47,88,93`, `card-service:37`, `notification-service:31`, `audit-service:29,36`.
Anyone who can reach the ports can create payments for arbitrary cards and dump all payments (card ids, decline reasons), cards (masked numbers, owner names), notifications, and — worst — `/api/outbox`, which exposes internal outbox state. For a bank domain, flag it explicitly in the defense even if it stays a lab tradeoff.
*Fix:* simple API-key/JWT middleware, restrict to localhost, and drop `/api/outbox` from the public surface (make it an internal port).

**S2 · medium — Raw internal error messages leaked to API clients.**
`services/payment-service/index.js:84` — `res.status(500).json({ error: e.message })` returns pg internals (constraint names, SQL fragments) to the caller.
*Fix:* log full error server-side, return generic `"internal error"` + correlation id.

**S3 · low/medium — Loose input validation on the public write endpoint.**
`services/payment-service/index.js:49-56`. `amount` is only checked via `Number(amount)`, so `amount: true` → 1, `amount: [5]` → 5, `amount: "0x10"` → 16 are all accepted; no upper bound (1e308 passes); `cardId`/`merchant` have no length caps (a ~100 KB body → ~100 KB DB rows and log lines). No API-level idempotency key, so a client retry double-charges.
*Fix:* require `typeof amount === 'number' && Number.isFinite(amt)` with business bounds (e.g. 0 < amt ≤ 1e9), cap string lengths (e.g. 64/128), accept an optional `Idempotency-Key` header.

**S4 · low — Log injection.** User-controlled `cardId`/`merchant` are interpolated verbatim into `console.log` in every service; newlines/ANSI escapes can forge log lines (e.g. fake "CARD BLOCKED" entries). *Fix:* truncate + strip control chars, or JSON-structured logging.

**S5 · low (lab-adjacent) — Host-published Postgres with user=password (`docker-compose.yml:55,70,85,100,115`) and kafka-ui on 8090 unauthenticated with `DYNAMIC_CONFIG_ENABLED=true` (`docker-compose.yml:44`, cluster config is editable from the UI).** Noting only; same class as the declared tradeoffs.

**Verified clean:** all SQL in all five services is fully parameterized — no injection (the `($2 || ' seconds')::interval` construction in `fraud-service:103` is unusual but parameterized and safe); no prototype-pollution vectors (no merging of user JSON into objects; express.json bodies are only destructured); no stored XSS (all responses are JSON via `res.json`, no HTML rendering anywhere).

---

## 2. BUGS

**B1 · high — Idempotency hole: dedup insert is not atomic with the handler.**
`common/kafka.js:100-109` — `firstTimeSeen()` inserts into `processed_events` via `pool.query` (autocommit, own pooled connection) *before* the handler runs; the handler's business writes run on *other* connections with no shared transaction. Two failure paths:
- Handler fails after the dedup row committed → message is parked in DLQ, but the eventId is permanently marked "processed". Replaying the DLQ message — the stated purpose of the DLQ in `demo/demo.md` ("Operator can inspect and replay") — will be **silently swallowed as a duplicate**.
- Process crashes mid-handler (before offset commit) → redelivery → "skip duplicate" → the event's business effect is lost with **no DLQ entry at all**: a payment can stay `PENDING` forever, or a card can be blocked with no `CardBlocked` event.

This converts at-least-once delivery into effectively **at-most-once processing** for the business write. *Fix:* in `startConsumer`, open one client: `BEGIN; INSERT INTO processed_events ... ON CONFLICT DO NOTHING RETURNING event_id`; only if `rowCount === 1`, run the handler with that same client; `COMMIT` on success, `ROLLBACK` + DLQ on failure. (Pass the client into handlers, e.g. `handler({ topic, evt, client })`.)

**B2 · high — Dual-write (no outbox) in fraud-service and card-service.**
`fraud-service/index.js:110-125` inserts `fraud_checks` (autocommit) then publishes `FraudVerdictIssued`; `card-service/index.js:65-85` updates `cards` to BLOCKED (autocommit) then publishes `CardBlocked`. If Kafka is down or the process dies between DB write and publish, DB and event stream diverge — and via B1 the dedup row blocks any retry: card is BLOCKED in its DB but the customer never gets the SMS; verdict is recorded but the payment stays PENDING. This is precisely the dual-write problem the project claims to have solved — but the outbox is implemented only in payment-service. *Fix:* give fraud/card an `outbox_events` table + reuse the existing relay (payment-service's relay is ~30 lines and already written), or at minimum document the weaker guarantee for these two producers.

**B3 · high — Async Express GET handlers crash the whole process on any DB error.**
`payment-service:88,93`, `fraud-service:72`, `card-service:37`, `notification-service:31`, `audit-service:29,36` — all `async (_req, res) => { await pool.query(...) }` without try/catch. Express 4 (package.json: express ^4.19.2) does not catch rejected promises from async handlers; Node ≥ 15 default turns the unhandled rejection into a process exit. One transient pool error (e.g. `docker compose restart postgres-payment`, idle-client ECONNRESET) kills the service mid-demo. Docker `restart: unless-stopped` masks it, but every service bounces and in-flight consumers die. *Fix:* wrap handler bodies in try/catch → 503, or a 5-line `asyncHandler` wrapper.

**B4 · high — If the DLQ publish itself fails, the consumer dies silently while /health stays UP.**
`common/kafka.js:97,109` — `await sendToDlq(...)` inside `eachMessage` is not wrapped. If the producer send throws (Kafka briefly unavailable — exactly when DLQ routing matters), the exception escapes `eachMessage`, kafkajs' runner crashes and disconnects the consumer (no `consumer.events.CRASH` listener, no restart logic), the process stays alive, Express keeps serving, and the static `/health` (all services, e.g. `payment-service:100`) keeps returning `UP`. The service silently stops consuming forever. *Fix:* try/catch + bounded retry/backoff around `sendToDlq` (or pause/seek the consumer), log `consumer.events.CRASH`, and make restart policy depend on a real healthcheck.

**B5 · medium — Night rule is evaluated on processing time, not event time.**
`fraud-service/index.js:56-57` — `evaluate(payment, …)` reads `payment.occurredAt`, but `evt.data` (built in `payment-service:57-59`) contains no `occurredAt`; the envelope carries it at the top level. `almatyHour(undefined)` falls back to `new Date()` — the *consumer's* clock. Under consumer lag or a replay-from-earliest (the idempotency demo itself!), a 05:59 payment processed at 06:00 escapes the night rule, and replayed history gets reclassified by replay time. Also internally inconsistent: velocity uses `evt.occurredAt` (`fraud-service:99`) while the night rule uses now().
*Fix:* `evaluate({ ...p, occurredAt: evt.occurredAt }, n)` and reject non-parseable `occurredAt` (see E1).

**B6 · medium — A blocked card has no enforcement effect; it keeps paying.**
Nothing in the payment path ever consults card status: payment-service and fraud-service never learn about blocks (card-service owns `cards.status`; no `CardBlocked` → payment/fraud flow). After card-003 is blocked for velocity, subsequent payments from card-003 are still APPROVED and COMPLETED — the block only produces an SMS. For a fraud platform this is the core business loop being open. *Fix (fits the event-driven design):* payment-service (or fraud-service) consumes `cards.card-blocked` and maintains a local `blocked_cards` view; decline new payments for blocked cards (bonus: emit a `PaymentDeclined` reason `card_blocked`).

**B7 · medium — Outbox relay: Kafka send inside the lock-holding transaction + overlapping runs + pool starvation.**
`payment-service/index.js:105-151` — `producer.send` (up to 20 exponential retries, `common/kafka.js:14`, can take minutes) executes *inside* the `BEGIN … FOR UPDATE SKIP LOCKED … COMMIT`, holding row locks for the whole send; `setInterval(…, 500)` (line 151) fires a new relay every 500 ms regardless of the previous run, each pending run holding one of only 5 pool clients (shared with REST + consumer); `pool.connect()` has no `connectionTimeoutMillis` (pg default = wait forever), so under Kafka slowness `POST /api/payments` hangs indefinitely, and relay errors are additionally swallowed by `.catch(() => {})` (line 151).
*Fix:* an in-flight guard (skip the tick if a relay is running), publish outside the transaction (claim rows with a `status='publishing'` update, then send, then mark published), and set `connectionTimeoutMillis` + `statement_timeout` in `common/db.js`.

**B8 · medium — `/health` is a tautology.** All services return static `UP` without touching DB or Kafka (e.g. `payment-service:100`). Combined with B4, a dead consumer is invisible to Docker and to the operator. *Fix:* check `SELECT 1` + consumer/producer connected state; add compose healthchecks on it.

**B9 · medium/low — Diagnostics count JSON log lines the services never emit.**
`tools/check-logs.sh:7,10` and `tools/demo-dlq.sh:14,18` grep `'"level":"error"'`, but all services log plain `console.log` text — the "error-lines: 0" printed during the defense demo is always 0 and proves nothing. *Fix:* grep plain `error|fatal`, or switch to structured logging.

---

## 3. EDGE CASES

**E1 · low — Envelope validated only by `eventId` presence.** `common/kafka.js:101`. Garbage `occurredAt` → `new Date('x')` → NaN hour → night rule silently disabled (fail-open, `fraud-service:50-52`); `version` is never checked (no evolution guard); a verdict event missing `verdict` is silently treated as DECLINED (`payment-service:143`, fail-closed — defensible, but log it). *Fix:* validate shape at consume (parseable `occurredAt`, known `eventType`, `version === 1`).

**E2 · low — DLQ entries are duplicated per consumer group and nobody consumes the DLQ.** The poison message is routed to `dead-letter` by *both* fraud-service and audit-service (both consume `payments.payment-created`), so each bad message appears twice with identical topic/partition/offset. The DLQ also has no consumer, no alert, and is absent from the audit trail. *Fix:* dedupe on (originalTopic, partition, offset), and add a small dead-letter consumer that at least logs/alerts.

**E3 · low — Clock mixing in the velocity window.** `payments_copy.occurred_at` is the *producer's* envelope time while the window is `now()` of fraud's DB (`fraud-service:103`). Same host/container clocks → fine for the lab; any drift changes the effective window. *Fix:* compute the window relative to the max stored `occurred_at`, or document the assumption.

**E4 · low — Unknown cards flow through to COMPLETED.** `card-xyz` payments pass fraud (no card existence check anywhere) and end COMPLETED; in card-service, the `rowCount === 0` branch logs "already blocked — idempotent skip" (`card-service:70`) even when the card never existed — misleading log. *Fix:* distinguish "not found" from "already blocked"; optionally emit an unknown-card event.

**E5 · low — `money()` can render "NaN KZT"** (`notification-service:37`) if a malformed-but-accepted event lacks `amount`. *Fix:* validate before formatting.

**E6 · low — Numeric extremes accepted:** `amount: 1e308` passes validation, stores fine in `numeric`, but renders as an enormous notification string; no business ceiling (see S3).

Poison-message handling itself was traced and is **correct**: `null` message value → TypeError → first catch → DLQ; non-JSON → DLQ; JSON primitives/arrays/`null` → `evt.eventId` undefined or TypeError → DLQ; `eventId: "no-type"` → pg uuid cast error → DLQ. `sendToDlq` truncates raw/error safely. Good.

---

## 4. CONVENTIONS / QUALITY

**C1 · low — No volumes for Postgres or Kafka** (`docker-compose.yml`): `docker compose down` wipes all data, consumer offsets, and the seeded cards. Correctness survives (fromBeginning + dedup) but history is lost. *Fix:* named volumes, or document the ephemerality.

**C2 · low — `ensureTopics` leaks the admin client on the error path** (`common/kafka.js:124-135`): `admin.disconnect()` is not in a `finally`.

**C3 · low — Dead middleware & image bloat:** `express.json()` on the four GET-only services (fraud/card/notification/audit); `Dockerfile` copies `tools/` into every service image (the poison publisher ships in all 5 containers — fine for the demo, note it).

**C4 · low — Comment inaccuracies:** `common/kafka.js:33` calls the partitioner "sticky" — `Partitioners.DefaultPartitioner` is the legacy murmur2 partitioner (ordering per key still holds, so behavior is correct; wording is not). README/demo claims were otherwise checked against the code and match.

**C5 · info — `compose` `tools` service** builds with `SVC: payment-service` and overrides the entrypoint — works (publish-poison needs `common/`), just slightly surprising; profiles usage is correct.

---

## What is done well

- **Transactional outbox in payment-service is textbook-correct**: payment + outbox row in one transaction (`payment-service:63-77`), relay with `FOR UPDATE SKIP LOCKED` (no double-publish across concurrent relays), `published_at` marked after send, at-least-once semantics stated honestly and paired with consumer dedup. `GET /api/outbox` is a nice demonstrable artifact.
- **All pool.connect() pairings are correct** — the only two manual clients (POST handler `:63`, relay `:105`) release in `finally` on every path; everything else uses `pool.query`. No connection leaks found.
- **SQL discipline**: 100% parameterized across all five services, including the tricky interval construction; verified no injection.
- **Idempotent card block** via conditional `UPDATE … WHERE status='ACTIVE' RETURNING` — no event is emitted on the no-op path, which is exactly right.
- **DLQ metadata is genuinely good**: originalTopic, partition, offset, truncated error and raw payload — enough to actually diagnose and replay.
- **Consistent envelope + key-based ordering** (cardId key, 3 partitions, one consumer per group, sequential eachMessage) — per-card ordering and therefore the velocity count are race-free by construction.
- **Sensible startup resilience**: waitForDb retry, producer/consumer/admin connect retries with bounded attempts, `pool.on('error')` handler (prevents idle-client crashes).
- **Compose hygiene**: healthchecks for Kafka and all 5 Postgres instances, `depends_on: condition: service_healthy`, KRaft single-node config correct, per-service DB isolation is real (no cross-service DB access anywhere).
- **Documentation quality**: README + demo.md trace the real architecture accurately (a rarity), and the acceptance-criteria checklist is truthful.

## Acceptance criteria check

| Requirement | Status |
|---|---|
| 4+ microservices, each own DB | ✅ 5 services, 5 isolated Postgres |
| Kafka | ✅ 3.7 KRaft, 3 partitions, KRaft healthcheck |
| ≥2 producers / ≥3 consumers | ✅ 3 producers (payment-relay, fraud, card) / 5 consumer groups |
| ≥2 business events | ✅ PaymentCreated, FraudVerdictIssued, CardBlocked (+ dead-letter) |
| Real business logic | ✅ 4-rule engine with correct thresholds, card blocking, notifications, audit |
| Claimed: outbox | ✅ payment-service only (see B2) |
| Claimed: idempotent consumers | ⚠️ hole B1 (dedup not transactional with handler) |
| Claimed: DLQ | ⚠️ B4 (DLQ-send failure kills consumer silently) |
| Claimed: key ordering / envelope | ✅ |

**Bottom line:** fix B1 (transactional dedup), B2 (outbox for fraud/card or document the gap), B3 (try/catch on GETs), B4 (guard sendToDlq + crash listener), and B5 (event-time for the night rule) — roughly a day of work — and this is a solid PASS with defensible answers for every failure-mode question at the defense.

---

## Appendix: fixes applied after this review (same day, 2026-11-29)

All four HIGH findings plus the cheap MED/SEC ones were fixed and re-verified on a fresh stack:

- **B1** — `common/kafka.js`: dedup insert + handler now run in ONE DB transaction (the client is
  passed into the handler); handler failure → ROLLBACK (dedup row rolled back too) → DLQ.
  **Proven live**: offsets reset to earliest → 7 events replayed → 7× "skip duplicate",
  `fraud_checks`/`outbox_events` unchanged (`tools/verify-idem.sh`).
- **B2** — fraud-service and card-service own `outbox_events` tables now; verdicts and card
  blocks are published by the shared relay `common/outbox.js` — no dual-write anywhere.
- **B3** — every GET handler wrapped in try/catch → 503 JSON, no process crash.
- **B4** — `sendToDlqSafe` with bounded retries; on final failure the original error is
  rethrown (at-least-once preserved) and a `consumer.events.CRASH` listener flips `/health`
  to DEGRADED — no silent consumer death.
- **B5/E3** — night rule and the velocity window run on EVENT time (`evt.occurredAt`); replay
  is deterministic instead of reclassifying history by replay clock.
- **B6** — payment-service consumes `cards.card-blocked` into a local `blocked_cards` view;
  new payments for blocked cards → 422, nothing written. **Proven live** (scenario S6).
- **B7** — shared relay with an in-flight guard (no overlapping 500ms runs); pool
  `connectionTimeoutMillis=5s`, `statement_timeout=10s` in `common/db.js`.
- **B8** — `/health` checks `SELECT 1` + consumer state (UP / DEGRADED / DOWN) in all 5 services.
- **S2/S3** — strict validation (typeof number, 1e9 cap, length caps, control characters
  rejected, upper-normalized country), JSON bodies for parse/limit failures (no HTML pages),
  generic 500s with details logged server-side. **Proven live**: `tools/security-probes.ps1` —
  22/24, the 2 "fails" are harness artifacts (raw newline / mangled quotes → both correctly
  rejected as `invalid JSON body`).
- **B9** — `check-logs.sh` / `demo-dlq.sh` grep plain error markers instead of JSON log lines
  the services never emitted.
- **E1** — envelope validated at consume: object shape, eventId, parseable `occurredAt`,
  `version === 1` → garbage is DLQ'd before the dedup table is touched.
- **E4/E5/C2/C3** — unknown-card vs already-blocked log split; NaN guard in `money()`;
  `admin.disconnect()` in `finally`; `express.json` removed from GET-only services.

**Re-verification on the fresh stack** — `tools/verify-scenarios.ps1` 15/15 (incl. the new
blocked-card 422), `tools/demo-dlq.sh` (poison → DLQ with metadata, 0 errors),
`tools/verify-idem.sh` (state unchanged under full redelivery), `tools/security-probes.ps1`
(22/24), `tools/forge-verdict.js` (replay deduped by all consumers; forged verdict applied —
the documented no-SASL bus tradeoff). 0 error lines across all 5 services after the full
attack suite.

**Remaining known tradeoffs (unchanged, by scope):** no REST auth, no Kafka SASL/TLS, no DLQ
consumer/alerting, no persistent volumes, `/api/outbox` exposure. Defense answers: API-key
middleware (or JWT), SASL/SCRAM + per-service ACLs, a DLQ alert consumer, named volumes.
