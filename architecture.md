# Usage Billing Pipeline — Architecture Guide

## Overview

The **usage-billing-pipeline** is a Kafka consumer service that processes usage events into billing records. It implements several reliability patterns to ensure **exactly-once billing semantics**: deduplication, transactional outbox, dead-letter queue, and periodic reconciliation.

This is the downstream consumer of the instrumentation-service.

---

## Data Flow

```
  ┌───────────┐     ┌──────────┐     ┌───────────┐     ┌──────────────────┐     ┌───────────┐
  │  Kafka    │────▶│ Consumer │────▶│  Dedup    │────▶│  Aggregator      │────▶│ PostgreSQL│
  │  Topic    │     │  Group   │     │  (Redis   │     │  (Transactional  │     │ (events + │
  │           │     │  (Sarama)│     │   SETNX)  │     │   Outbox)        │     │  billing  │
  └───────────┘     └────┬─────┘     └───────────┘     └──────────────────┘     │  + outbox)│
                         │                                                       └─────┬─────┘
                         │ on failure                                                   │
                         ▼                                                               │
                   ┌───────────┐                      ┌─────────────┐                   │
                   │  DLQ      │                      │  Outbox     │◀──────────────────┘
                   │  (Kafka + │                      │  Publisher  │─────▶ Kafka (downstream)
                   │   Postgres)│                      │  (poller)   │
                   └───────────┘                      └─────────────┘

                                                      ┌─────────────┐
                                                      │ Reconciler  │  (periodic)
                                                      │ raw vs agg  │──▶ Prometheus gauge
                                                      └─────────────┘
```

### Flow Summary
1. **Consumer** reads messages from a Kafka topic using a consumer group
2. **Dedup** checks Redis (SET NX) to skip already-processed events
3. **Aggregator** validates the event, then calls the Store to persist atomically:
   - Insert raw event (ON CONFLICT DO NOTHING)
   - Upsert billing record (increment quantity + count)
   - Write outbox entry (for downstream notification)
4. On any failure, the **DLQ** handler sends the message to a DLQ Kafka topic + Postgres table
5. **Outbox Publisher** polls unpublished outbox entries and publishes them downstream
6. **Reconciler** periodically compares raw event counts vs aggregated totals

---

## Package Breakdown

| Package | Path | Responsibility |
|---------|------|----------------|
| `main` | `cmd/pipeline/main.go` | Wires all dependencies, starts consumer, manages shutdown |
| `config` | `internal/config/` | Loads Kafka, Redis, Postgres, Health, Metrics config from env vars |
| `model` | `internal/model/` | Domain types: `UsageEvent`, `BillingRecord`, `OutboxEntry`, validation |
| `metrics` | `internal/metrics/` | Prometheus metrics: consumed, deduped, aggregated, DLQ, drift |
| `consumer` | `internal/consumer/` | Sarama consumer group handler: deserialise → dedup → aggregate → DLQ |
| `dedup` | `internal/dedup/` | Redis SET NX deduplication with configurable TTL |
| `aggregator` | `internal/aggregator/` | Validates events, delegates to Store interface for atomic persistence |
| `storage` | `internal/storage/` | PostgreSQL: transactional outbox (insert event + upsert billing + write outbox) |
| `dlq` | `internal/dlq/` | Sends failed messages to DLQ Kafka topic + persists to Postgres |
| `outbox` | `internal/outbox/` | Polls outbox table, publishes to Kafka, marks as published |
| `reconciler` | `internal/reconciler/` | Periodic raw-vs-aggregated count check, reports drift |
| `health` | `internal/health/` | /healthz (liveness) and /readyz (readiness) for Kubernetes |

---

## Key Design Patterns

### 1. Transactional Outbox (storage + outbox)
The core reliability pattern. Instead of writing to Postgres AND publishing to Kafka separately (which could fail between the two), we:
1. Write **everything** to Postgres in ONE transaction (event + billing record + outbox entry)
2. A separate **outbox poller** reads unpublished entries and publishes them to Kafka

This guarantees that every persisted event is eventually published, even after crashes.

### 2. Defensive Serialisation (storage)
All `json.Marshal` calls in the storage layer check for errors — both for event metadata (`jsonOrEmpty` helper returns `"{}"` on nil/error) and outbox payloads (rolls back the transaction on failure). This prevents corrupt JSON from reaching PostgreSQL JSONB columns.

### 3. Idempotency / Deduplication (dedup)
Kafka guarantees at-least-once delivery, meaning messages may be redelivered. Redis SET NX provides a fast idempotency check:
- First time: key is set → process the event
- Second time: key exists → skip (duplicate)
- Keys expire after a TTL (e.g., 24 hours)

### 4. Dead-Letter Queue (dlq)
Messages that can't be processed (parse errors, validation failures, DB errors) are sent to a DLQ rather than being lost or blocking the pipeline. The DLQ writes to both Kafka (for automated reprocessing) and Postgres (for manual investigation).

### 5. Reconciliation (reconciler)
A periodic job that compares raw event counts against aggregated billing totals. Any difference indicates data integrity issues. Drift is reported via a Prometheus gauge for alerting.

**Month boundary handling**: The reconciler uses `time.AddDate(0, -1, 0)` to derive the previous month, correctly handling the January→December year boundary (e.g., running in Jan 2025 reconciles Dec 2024).

**Index-friendly query**: Raw event counts use a range-based `WHERE timestamp >= $1 AND timestamp < $2` with epoch-millis boundaries, allowing PostgreSQL to use the timestamp index instead of a full table scan with `to_char(to_timestamp(...))`.

### 6. Consumer Group Rebalancing (consumer)
The Kafka consumer uses Sarama's consumer group abstraction, which automatically handles partition assignment and rebalancing. The `Run()` method loops to re-join after rebalances.

---

## Go Patterns You'll Encounter

| Pattern | Where | What It Teaches |
|---------|-------|-----------------|
| Interfaces (small, focused) | aggregator, dlq, reconciler, outbox | "Accept interfaces, return structs" |
| Consumer group handler | consumer | Implementing Sarama's 3-method interface |
| Ticker + done channel | outbox, reconciler | Background worker with graceful stop |
| sync.WaitGroup | outbox, reconciler | Waiting for goroutines to finish |
| Atomic operations | health (atomic.Bool) | Thread-safe flag without mutex |
| Error wrapping (%w) | config, storage, aggregator | Error chain for `errors.Is()` |
| Sentinel errors | model | Named errors for type-safe checks |
| Blank import (`_ "lib/pq"`) | storage | PostgreSQL driver registration |
| Table-driven tests | consumer_test, dedup_test, aggregator_test | Standard Go testing pattern |
| Mock / test doubles | aggregator_test, dedup_test | Interface-based testing |
| Transactional SQL | storage | `db.Begin()` / `tx.Exec()` / `tx.Commit()` |
| Context cancellation | main, consumer | Propagating shutdown through the pipeline |
| Channel close for broadcast | consumer (ready) | Signalling multiple readers |
| ON CONFLICT (upsert) | storage | Idempotent SQL inserts |

---

## Reliability Stack

```
Layer 1: Deduplication     → Redis SET NX prevents processing duplicates
Layer 2: Idempotent SQL    → ON CONFLICT DO NOTHING prevents duplicate rows
Layer 3: Transactional     → Single Postgres transaction for atomicity
Layer 4: Outbox Pattern    → Ensures events are eventually published
Layer 5: DLQ               → Failed messages are never lost
Layer 6: Reconciliation    → Periodic verification of data integrity
```

---

## Docker Compose Topology

The service depends on:
- **Kafka** (+ Zookeeper): Source topic for usage events, DLQ topic, outbox destination topic
- **Redis**: Deduplication key store (SET NX with TTL)
- **PostgreSQL**: Event storage, billing records, outbox table, DLQ audit table (default `sslmode=require`)
- **Prometheus**: Metrics scraping from `/metrics`

---

## Health Endpoints

| Endpoint | Purpose | Kubernetes Probe |
|----------|---------|------------------|
| `/healthz` | Is the process alive? | Liveness probe |
| `/readyz` | Are all components initialised? | Readiness probe |

---

## Suggested Reading Order

1. **`internal/model/event.go`** — Start here. Understand `UsageEvent`, `BillingRecord`, `OutboxEntry`.
2. **`internal/config/config.go`** — See how Kafka, Redis, Postgres config is loaded.
3. **`internal/dedup/dedup.go`** — Simple but critical: Redis SET NX for idempotency.
4. **`internal/storage/postgres.go`** — The transactional outbox: three writes in one transaction.
5. **`internal/aggregator/aggregator.go`** — Validates and delegates to Store (interface pattern).
6. **`internal/consumer/consumer.go`** — The main pipeline: Kafka → dedup → aggregate → DLQ.
7. **`internal/dlq/dlq.go`** — How failed messages are handled.
8. **`internal/outbox/outbox.go`** — The outbox poller that publishes to Kafka.
9. **`internal/reconciler/reconciler.go`** — Periodic data integrity checks.
10. **`internal/health/health.go`** — Kubernetes liveness and readiness probes.
11. **`cmd/pipeline/main.go`** — How everything is wired together.
12. **Test files** — See mocks, table-driven tests, and testing strategies.
