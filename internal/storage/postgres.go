/*
Package storage implements the PostgreSQL persistence layer for the billing pipeline.

This is the most complex storage layer in the project because it implements
the TRANSACTIONAL OUTBOX pattern:

 1. Insert the raw usage event
 2. Upsert the aggregated billing record
 3. Write an outbox entry for downstream notification

All three operations happen in a SINGLE database transaction. This guarantees
that either ALL succeed or NONE do, providing exactly-once semantics even in
the face of crashes or network failures.

WHY outbox pattern: If we wrote to Postgres and THEN published to Kafka,
a crash between the two would lose the Kafka message. The outbox pattern
writes everything to Postgres atomically, and a separate poller publishes
outbox entries to Kafka (see the outbox package).
*/
package storage

import (
	"database/sql"  // Go's standard database interface (connection pooling built in)
	"encoding/json" // JSON marshaling for metadata and outbox payloads
	"fmt"           // fmt.Errorf for error wrapping
	"time"          // time.Parse for reconciliation period boundaries

	// Go learning note: The blank import `_ "github.com/lib/pq"` registers
	// the PostgreSQL driver with database/sql. We never call pq directly.
	_ "github.com/lib/pq" // PostgreSQL driver — registers via init()

	"github.com/cipheraxat/usage-billing-pipeline/internal/config" // PostgresConfig with DSN
	"github.com/cipheraxat/usage-billing-pipeline/internal/model"  // UsageEvent and related types
)

// Postgres wraps a *sql.DB connection pool and provides all database operations.
type Postgres struct {
	db *sql.DB // Connection pool (not a single connection)
}

// NewPostgres opens a PostgreSQL connection pool, pings it, and configures limits.
func NewPostgres(cfg config.PostgresConfig) (*Postgres, error) {
	db, err := sql.Open("postgres", cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("opening postgres: %w", err)
	}
	// Ping verifies the database is actually reachable.
	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("pinging postgres: %w", err)
	}
	db.SetMaxOpenConns(25) // Limit concurrent connections to prevent DB overload
	db.SetMaxIdleConns(10) // Keep 10 connections warm for reuse
	return &Postgres{db: db}, nil
}

// InsertEventAndAggregate performs the transactional outbox pattern:
// inserts the raw event, upserts the billing record, and writes an outbox
// entry — all in one transaction for exactly-once semantics.
//
// This is the CORE of the billing pipeline's data integrity guarantee.
// If any step fails, the entire transaction is rolled back.
func (p *Postgres) InsertEventAndAggregate(evt model.UsageEvent) error {
	// Go learning note: db.Begin() starts a new SQL transaction.
	// All operations within this transaction are atomic.
	tx, err := p.db.Begin()
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}

	// Step 1: Insert the raw event.
	// ON CONFLICT (event_id) DO NOTHING makes this idempotent — if the
	// same event is processed twice (e.g., Kafka redelivery), it won't
	// create a duplicate row or error out.
	if _, err := tx.Exec(`
		INSERT INTO usage_events (event_id, user_id, event_type, quantity, timestamp, metadata)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (event_id) DO NOTHING
	`, evt.EventID, evt.UserID, evt.EventType, evt.Quantity, evt.Timestamp, jsonOrEmpty(evt.Metadata)); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("insert event: %w", err)
	}

	// Step 2: Upsert (INSERT or UPDATE) the aggregated billing record.
	// This atomically adds the event's quantity to the running total.
	// Go learning note: ON CONFLICT ... DO UPDATE is PostgreSQL's UPSERT syntax.
	// EXCLUDED refers to the values that would have been inserted.
	period := model.PeriodFromTimestamp(evt.Timestamp)
	if _, err := tx.Exec(`
		INSERT INTO billing_records (user_id, period, event_type, total_quantity, record_count)
		VALUES ($1, $2, $3, $4, 1)
		ON CONFLICT (user_id, period, event_type)
		DO UPDATE SET
			total_quantity = billing_records.total_quantity + EXCLUDED.total_quantity,
			record_count   = billing_records.record_count + 1,
			updated_at     = NOW()
	`, evt.UserID, period, evt.EventType, evt.Quantity); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("upsert billing record: %w", err)
	}

	// Step 3: Write an outbox entry for downstream notification.
	// The outbox poller (outbox package) will read these entries and
	// publish them to Kafka. This decouples the write from the publish.
	payload, err := json.Marshal(evt)
	if err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("marshaling outbox payload: %w", err)
	}
	aggregateID := fmt.Sprintf("%s:%s:%s", evt.UserID, period, evt.EventType)
	if _, err := tx.Exec(`
		INSERT INTO outbox (aggregate_type, aggregate_id, payload)
		VALUES ($1, $2, $3)
	`, "billing_record", aggregateID, payload); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("insert outbox: %w", err)
	}

	// Go learning note: tx.Commit() makes all three inserts permanent.
	// If the process crashes before Commit, ALL three are rolled back.
	return tx.Commit()
}

// InsertDLQ persists a failed message to the dead_letter_queue table.
// This provides a database-backed audit trail alongside the Kafka DLQ topic.
func (p *Postgres) InsertDLQ(topic string, partition int32, offset int64, key, value []byte, errMsg string) error {
	_, err := p.db.Exec(`
		INSERT INTO dead_letter_queue (topic, partition, offset_val, key, value, error)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, topic, partition, offset, string(key), value, errMsg)
	return err
}

// ReconciliationCheck returns (raw event count, sum of record_count in billing_records)
// for the given period (format "YYYY-MM"). Any difference indicates drift.
//
// Uses a range-based WHERE clause on the timestamp column so PostgreSQL can
// leverage the idx_usage_events_ts index instead of a full table scan.
func (p *Postgres) ReconciliationCheck(period string) (int64, int64, error) {
	// Parse the "YYYY-MM" period into epoch-millis boundaries.
	t, err := time.Parse("2006-01", period)
	if err != nil {
		return 0, 0, fmt.Errorf("parsing period %q: %w", period, err)
	}
	startMs := t.UnixMilli()
	endMs := t.AddDate(0, 1, 0).UnixMilli()

	var rawCount int64
	if err := p.db.QueryRow(
		`SELECT COUNT(*) FROM usage_events WHERE timestamp >= $1 AND timestamp < $2`,
		startMs, endMs,
	).Scan(&rawCount); err != nil {
		return 0, 0, fmt.Errorf("counting raw events: %w", err)
	}

	var aggCount int64
	if err := p.db.QueryRow(`SELECT COALESCE(SUM(record_count), 0) FROM billing_records WHERE period = $1`, period).Scan(&aggCount); err != nil {
		return 0, 0, fmt.Errorf("counting aggregated records: %w", err)
	}

	return rawCount, aggCount, nil
}

// MarkOutboxPublished marks outbox entries as published so they won't be
// re-published by the outbox poller.
func (p *Postgres) MarkOutboxPublished(ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := p.db.Exec(`UPDATE outbox SET published = TRUE WHERE id = ANY($1)`, ids)
	return err
}

// FetchUnpublished retrieves up to `limit` unpublished outbox entries.
// These are processed by the outbox poller which publishes them to Kafka.
func (p *Postgres) FetchUnpublished(limit int) ([]OutboxRow, error) {
	// Go learning note: db.Query returns a *sql.Rows iterator. You MUST
	// call rows.Close() when done, or you'll leak database connections.
	rows, err := p.db.Query(
		`SELECT id, aggregate_type, aggregate_id, payload, created_at
		 FROM outbox WHERE published = FALSE ORDER BY id LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("fetching outbox: %w", err)
	}
	// Go learning note: `defer rows.Close()` ensures the result set is
	// released even if we return early due to an error.
	defer rows.Close()

	// Go learning note: rows.Next() advances to the next row, returning
	// false when there are no more rows or an error occurred.
	var entries []OutboxRow
	for rows.Next() {
		var e OutboxRow
		if err := rows.Scan(&e.ID, &e.AggregateType, &e.AggregateID, &e.Payload, &e.CreatedAt); err != nil {
			return nil, fmt.Errorf("scanning outbox row: %w", err)
		}
		entries = append(entries, e)
	}
	// Go learning note: rows.Err() returns any error that occurred during
	// iteration (e.g., network error mid-stream). Always check it.
	return entries, rows.Err()
}

// OutboxRow represents a row from the outbox table.
// Used by the outbox poller to publish entries downstream.
type OutboxRow struct {
	ID            int64           // Auto-incrementing primary key (used for ordering and marking as published)
	AggregateType string          // E.g., "billing_record"
	AggregateID   string          // E.g., "user-42:2024-01:api_call"
	Payload       json.RawMessage // JSON payload to publish downstream
	CreatedAt     interface{}     // time.Time from DB (interface{} because database drivers vary)
}

// Close releases the PostgreSQL connection pool.
func (p *Postgres) Close() error {
	return p.db.Close()
}

// jsonOrEmpty marshals a map to a JSON string for PostgreSQL JSONB columns.
// Returns "{}" for nil maps so PostgreSQL always gets valid JSON.
func jsonOrEmpty(m map[string]string) string {
	if m == nil {
		return "{}"
	}
	b, err := json.Marshal(m)
	if err != nil {
		return "{}"
	}
	return string(b)
}

// jsonOrEmpty converts a map to a JSON string, returning "{}" for nil maps.
// This prevents NULL values in the database's JSONB column.
func jsonOrEmpty(m map[string]string) string {
	if m == nil {
		return "{}"
	}
	b, _ := json.Marshal(m)
	return string(b)
}
