/*
Package model defines the domain types for the billing pipeline.

This package contains:
  - UsageEvent: a raw usage event consumed from Kafka
  - BillingRecord: an aggregated billing row
  - OutboxEntry: a row in the transactional outbox table
  - Validation logic and sentinel errors

The types are free of infrastructure concerns — no database or Kafka imports.
This follows clean architecture: domain models are at the centre with no
outward dependencies.
*/
package model

import (
	"errors" // errors.New for sentinel error values
	"fmt"    // fmt.Sprintf for formatting period strings
	"time"   // time.Now for default timestamps; time.UnixMilli for period calculation
)

// Sentinel errors for validation. Callers can use errors.Is() to check
// which specific validation rule failed.
var (
	ErrMissingEventID = errors.New("event_id is required")
	ErrMissingUserID  = errors.New("user_id is required")
	ErrMissingType    = errors.New("event_type is required")
	ErrBadQuantity    = errors.New("quantity must be positive")
)

// UsageEvent is a raw event consumed from Kafka.
// Each event represents one unit of usage (e.g., an API call, a storage write).
type UsageEvent struct {
	EventID   string            `json:"event_id"`           // Globally unique ID for idempotency (also the Redis dedup key)
	UserID    string            `json:"user_id"`            // Which user/tenant generated this usage
	EventType string            `json:"event_type"`         // Category of usage, e.g., "api_call", "storage_gb"
	Quantity  float64           `json:"quantity"`           // How much was used (e.g., 1 API call, 0.5 GB)
	Timestamp int64             `json:"timestamp"`          // When the usage occurred (Unix milliseconds)
	Metadata  map[string]string `json:"metadata,omitempty"` // Optional key-value pairs for additional context
}

// Validate checks that all required fields are present and sets defaults.
// Uses a pointer receiver (*UsageEvent) because it may mutate Timestamp.
func (e *UsageEvent) Validate() error {
	if e.EventID == "" {
		return ErrMissingEventID
	}
	if e.UserID == "" {
		return ErrMissingUserID
	}
	if e.EventType == "" {
		return ErrMissingType
	}
	// Quantity must be positive — zero or negative usage doesn't make sense.
	if e.Quantity <= 0 {
		return ErrBadQuantity
	}
	// Default timestamp to "now" if the producer didn't set one.
	if e.Timestamp == 0 {
		e.Timestamp = time.Now().UnixMilli()
	}
	return nil
}

// BillingRecord is an aggregated row keyed by (user, period, event_type).
// It accumulates total usage for a given user in a given month.
//
// Example: UserID="user-42", Period="2024-01", EventType="api_call",
// TotalQuantity=15342.0, RecordCount=15342
type BillingRecord struct {
	UserID        string  `json:"user_id"`        // The user/tenant being billed
	Period        string  `json:"period"`         // Billing period, e.g., "2024-01" (year-month)
	EventType     string  `json:"event_type"`     // Usage category
	TotalQuantity float64 `json:"total_quantity"` // Sum of all event quantities in this period
	RecordCount   int     `json:"record_count"`   // Number of events aggregated (for reconciliation)
}

// PeriodFromTimestamp returns "YYYY-MM" for the given millisecond timestamp.
// This is used to bucket events into monthly billing periods.
func PeriodFromTimestamp(ts int64) string {
	// Go learning note: time.UnixMilli converts a Unix timestamp (ms) to a
	// time.Time value. We then extract Year() and Month() for the period key.
	t := time.UnixMilli(ts)
	return fmt.Sprintf("%d-%02d", t.Year(), t.Month())
}

// OutboxEntry represents a row in the transactional outbox table.
// The outbox pattern ensures that database writes and event publishing
// happen atomically (see the aggregator and outbox packages for details).
type OutboxEntry struct {
	AggregateType string `json:"aggregate_type"` // Type of aggregate, e.g., "billing_record"
	AggregateID   string `json:"aggregate_id"`   // Unique ID for the aggregate, e.g., "user:period:type"
	Payload       []byte `json:"payload"`        // JSON-encoded event data
}
