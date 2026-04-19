/*
Package outbox implements the outbox polling publisher.

The TRANSACTIONAL OUTBOX pattern works in two phases:
 1. The aggregator writes events + billing records + outbox entries in one
    database transaction (see storage package).
 2. This Publisher polls the outbox table periodically, publishes unpublished
    entries to Kafka, then marks them as published.

This guarantees that every event written to the database is eventually published
to Kafka, even if the process crashes between writes. This is the "eventual
consistency" part of the exactly-once guarantee.

Go learning note: This uses the same ticker + done channel pattern as the
reconciler. The sync.WaitGroup ensures Stop() blocks until the goroutine exits.
*/
package outbox

import (
	"context"       // context.Context for the Run() convenience method
	"encoding/json" // json.RawMessage for storing arbitrary JSON payloads
	"log/slog"      // Structured logging
	"sync"          // sync.WaitGroup for goroutine lifecycle management
	"time"          // time.NewTicker for periodic polling

	"github.com/IBM/sarama" // Sarama Kafka client for publishing outbox entries
)

// Store provides access to unpublished outbox entries in the database.
// Go learning note: This interface is defined HERE (where it's used), not
// in the storage package (where it's implemented). This is Go's convention:
// "accept interfaces, return structs."
type Store interface {
	FetchUnpublished(limit int) ([]Entry, error) // Get unpublished entries
	MarkOutboxPublished(ids []int64) error       // Mark entries as published
}

// Entry represents a row from the outbox table.
type Entry struct {
	ID            int64           // Auto-incrementing primary key
	AggregateType string          // E.g., "billing_record"
	AggregateID   string          // E.g., "user-42:2024-01:api_call"
	Payload       json.RawMessage // JSON payload to publish downstream
	CreatedAt     time.Time       // When the outbox entry was created
}

// Publisher polls the outbox table and publishes unpublished entries to Kafka.
//
// Go learning note: The Publisher uses the common Go pattern for background
// workers: a goroutine with a ticker for periodic work, a `done` channel
// for shutdown signalling, and a sync.WaitGroup to wait for cleanup.
type Publisher struct {
	store    Store               // Database access for outbox entries
	producer sarama.SyncProducer // Kafka producer for publishing
	topic    string              // Destination Kafka topic
	interval time.Duration       // How often to poll (e.g., 5 seconds)
	batch    int                 // Max entries to fetch per poll cycle
	// Go learning note: `done` is a signalling channel. Closing it unblocks
	// the select in the goroutine, causing a graceful shutdown.
	done chan struct{}
	wg   sync.WaitGroup // Tracks the background goroutine for graceful stop
}

// New creates an outbox Publisher.
func New(store Store, producer sarama.SyncProducer, topic string, interval time.Duration, batchSize int) *Publisher {
	return &Publisher{
		store:    store,
		producer: producer,
		topic:    topic,
		interval: interval,
		batch:    batchSize,
		done:     make(chan struct{}),
	}
}

// Start launches the polling goroutine.
// Go learning note: wg.Add(1) MUST be called before the goroutine starts.
// The goroutine calls wg.Done() when it exits. This pattern lets Stop()
// use wg.Wait() to block until the goroutine has finished.
func (p *Publisher) Start() {
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		// Go learning note: time.NewTicker creates a channel that receives
		// a value at regular intervals. Always defer ticker.Stop() to
		// release the timer resources.
		ticker := time.NewTicker(p.interval)
		defer ticker.Stop()

		for {
			// Go learning note: `select` listens on multiple channels.
			// Whichever channel receives first "wins" that iteration.
			select {
			case <-ticker.C:
				// Timer fired → poll for unpublished entries.
				p.poll()
			case <-p.done:
				// Shutdown signal → drain any remaining entries, then exit.
				p.poll() // Final drain
				return
			}
		}
	}()
}

// Stop signals the polling goroutine to stop and waits for it to finish.
// Go learning note: close(p.done) unblocks the `case <-p.done` in the select,
// and p.wg.Wait() blocks until the goroutine has called wg.Done().
func (p *Publisher) Stop() {
	close(p.done)
	p.wg.Wait()
}

// poll fetches unpublished outbox entries, publishes them to Kafka, and
// marks them as published. This is the core loop of the outbox pattern.
func (p *Publisher) poll() {
	// Fetch up to `batch` unpublished entries from PostgreSQL.
	entries, err := p.store.FetchUnpublished(p.batch)
	if err != nil {
		slog.Error("outbox fetch failed", "error", err)
		return
	}
	if len(entries) == 0 {
		return // Nothing to publish
	}

	// Build Kafka messages from outbox entries.
	msgs := make([]*sarama.ProducerMessage, 0, len(entries))
	ids := make([]int64, 0, len(entries))

	for _, e := range entries {
		msgs = append(msgs, &sarama.ProducerMessage{
			Topic: p.topic,
			Key:   sarama.StringEncoder(e.AggregateID),
			Value: sarama.ByteEncoder(e.Payload),
			Headers: []sarama.RecordHeader{
				{Key: []byte("aggregate_type"), Value: []byte(e.AggregateType)},
			},
		})
		ids = append(ids, e.ID)
	}

	// Publish the batch to Kafka.
	if err := p.producer.SendMessages(msgs); err != nil {
		slog.Error("outbox publish failed", "error", err, "count", len(msgs))
		return
	}

	// Mark the entries as published in the database so they won't be
	// re-fetched in the next poll cycle.
	if err := p.store.MarkOutboxPublished(ids); err != nil {
		slog.Error("failed to mark outbox entries published", "error", err)
		return
	}

	slog.Info("outbox published", "count", len(ids))
}

// Run is a convenience wrapper that starts the publisher and blocks until
// ctx is cancelled. Useful when you want to run the publisher as a goroutine
// that responds to context cancellation.
func (p *Publisher) Run(ctx context.Context) {
	p.Start()
	<-ctx.Done() // Block until the context is cancelled
	p.Stop()
}
