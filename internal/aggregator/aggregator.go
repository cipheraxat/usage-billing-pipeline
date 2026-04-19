/*
Package aggregator validates usage events and persists them using the
transactional outbox pattern for exactly-once billing semantics.

The Aggregator has a single responsibility: validate the event, then hand
it to the Store for atomic persistence. It does NOT know about Kafka,
Redis, or any other infrastructure — only the Store interface.

Go learning note: By depending on an interface (Store) rather than a concrete
type (*storage.Postgres), the Aggregator is testable with a mock store.
This is the Dependency Inversion Principle in action.
*/
package aggregator

import (
	"fmt"      // fmt.Errorf for error wrapping with context
	"log/slog" // Structured logging at debug level

	"github.com/cipheraxat/usage-billing-pipeline/internal/metrics" // Prometheus counters
	"github.com/cipheraxat/usage-billing-pipeline/internal/model"   // UsageEvent domain type
)

// Store abstracts the transactional persistence layer.
// Go learning note: Interfaces in Go are defined where they're USED
// (here in aggregator), not where they're IMPLEMENTED (in storage).
// This is called the "accept interfaces, return structs" principle.
// The interface has a single method — this follows the Go proverb:
// "The bigger the interface, the weaker the abstraction."
type Store interface {
	InsertEventAndAggregate(evt model.UsageEvent) error
}

// Aggregator validates and persists usage events using the transactional
// outbox pattern for exactly-once billing semantics.
type Aggregator struct {
	store   Store            // Persistence layer (interface, not concrete type)
	metrics *metrics.Metrics // Prometheus counters for observability
}

// New creates an Aggregator with the given store and metrics.
func New(store Store, m *metrics.Metrics) *Aggregator {
	return &Aggregator{store: store, metrics: m}
}

// Process validates and persists a single usage event.
// The Store implementation ensures the raw insert, billing upsert, and
// outbox write happen atomically in a single database transaction.
func (a *Aggregator) Process(evt model.UsageEvent) error {
	// First, validate the event. Invalid events are rejected immediately
	// (they'll be sent to the DLQ by the consumer).
	if err := evt.Validate(); err != nil {
		a.metrics.ValidationErrors.Inc()
		// Go learning note: fmt.Errorf with %w wraps the error, allowing
		// callers to use errors.Is(err, model.ErrMissingEventID) etc.
		return fmt.Errorf("validation: %w", err)
	}

	// Persist: insert raw event + upsert billing record + write outbox entry.
	if err := a.store.InsertEventAndAggregate(evt); err != nil {
		return fmt.Errorf("aggregate: %w", err)
	}

	a.metrics.EventsAggregated.Inc()
	slog.Debug("aggregated event", "event_id", evt.EventID, "user_id", evt.UserID)
	return nil
}
