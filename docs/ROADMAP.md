# 🗺️ ChargeGrid Roadmap

The base project (Phase 1) is given to you. **Every phase after that, you build yourself**, one at a
time. Each phase fixes a real weakness of the previous one, which is exactly how architecture
evolves in real companies.

---

## Phase 1: Understand the base ✅ (given)
Run it, read every file, do all 10 experiments in the README. Be able to draw the architecture
diagram from memory and explain why each broker is where it is.

---

## Phase 2: Reliability patterns
*Goal: no message lost, no message processed twice in a harmful way.*

- **Transactional outbox**: in `POST /sessions`, insert the session *and* an `outbox` row in one DB
  transaction. A separate relay process publishes outbox rows to RabbitMQ and marks them sent.
  Kills the dual-write bug.
- **Idempotent consumer table**: a `processed_messages(message_id)` table; skip any `messageId`
  already seen. Apply it to the station-events consumer.
- **RabbitMQ retry with delay**: instead of dead-lettering immediately, route failed messages to a
  `retry` queue with a TTL that dead-letters *back* into the main queue. After N attempts, the real DLQ.
- **Heartbeats + watchdog**: chargers send a heartbeat every 10s; a BullMQ **repeatable job** finds
  `CHARGING` sessions whose charger went silent and closes them (fixes experiment 10).
- **DLQ tooling**: an endpoint to inspect and replay dead-lettered messages.

---

## Phase 3: Payment gateway architecture 💳
*Goal: learn how money moves safely through distributed systems.*

EV charging is a great payments case study because **you don't know the final amount when the
session starts**, the same problem petrol pumps and hotels have.

- **Mock payment gateway service**: behaves like Razorpay/Stripe: API calls return immediately,
  the real result arrives later as a **webhook**. Make it misbehave on purpose: slow, duplicate,
  and out-of-order webhooks.
- **Authorize → capture → void**: on start, place a hold (e.g. ₹500). On finish, capture only the
  actual amount and release the rest. If the session fails, void the hold.
- **Payment state machine**: `CREATED → AUTHORIZED → CAPTURED / VOIDED / FAILED → REFUNDED`,
  with guarded transitions (the same `WHERE status = ...` trick you've already seen).
- **Idempotency keys**: every call to the gateway carries a key, so a retry never charges twice.
  Also accept `Idempotency-Key` on your own `POST /sessions`.
- **Webhook security**: HMAC signature verification, replay protection with timestamps.
- **Money done right**: integer paise, never floats. A **double-entry ledger** table where every
  movement is a debit and a matching credit.
- **Saga for "start session"**: reserve funds → command charger → on failure, compensate (void).
  Compare **orchestration** (a payment-orchestrator service drives the steps) with **choreography**
  (services react to each other's events). Build one, discuss the other.
- **Reconciliation**: a nightly BullMQ repeatable job compares the gateway's settlement report with
  your ledger and flags mismatches. Every real fintech has this.
- **Refunds and disputes** as events on Kafka, so finance and analytics can consume them.

---

## Phase 4: Observability
*Goal: answer "where did this session get stuck?" in under a minute.*

- **Correlation IDs**: generate one per HTTP request and pass it through RabbitMQ headers, Kafka
  headers and BullMQ job data. Log it everywhere.
- **OpenTelemetry distributed tracing** across HTTP → RabbitMQ → Kafka → BullMQ, viewed in Jaeger.
- **Metrics**: Kafka consumer lag, RabbitMQ queue depth, BullMQ failed-job count → Prometheus + Grafana.
- **Alerts**: DLQ not empty, lag growing, timeout rate spiking.

---

## Phase 5: Event-driven architecture, deeper
- **Event schemas and versioning**: JSON Schema or Avro with a schema registry; what happens when a
  producer adds or renames a field?
- **CQRS**: a read-optimized "driver dashboard" store built from Kafka events, separate from the
  write model.
- **Event sourcing**: rebuild a session's whole state purely from its events.
- **Exactly-once semantics**: Kafka transactions and idempotent producers, and why "exactly once"
  is usually "at-least-once + idempotency" in practice.
- **Real-time push**: Server-Sent Events or WebSockets streaming live kWh to the driver app, fed by Kafka.

---

## Phase 6: Scale and resilience
- **API gateway + auth** (JWT), **rate limiting** per user and per charger.
- **Circuit breaker** around the payment gateway; graceful degradation when it's down.
- **Backpressure**: what happens when telemetry arrives faster than metering can write to Postgres?
  Batching, `eachBatch`, bulk upserts.
- **Partitioning strategy**: what if one mega-station produces 50x more data? Hot partitions.
- **Containerize every service**, then run it on Kubernetes with horizontal scaling.
- **Load test** with k6: 1,000 simulated chargers.

---

## Phase 7: Write it up
Turn each phase into a short design doc (problem, options considered, decision, trade-offs).
That's your system-design interview material, and a strong GitHub README.
