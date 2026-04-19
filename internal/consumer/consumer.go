/*
Package consumer implements a Kafka consumer group that orchestrates the
message processing pipeline: deserialise → deduplicate → aggregate → DLQ.

Kafka Consumer Groups:
  - A consumer group is a set of consumers that cooperate to consume a topic.
  - Kafka assigns partitions to consumers automatically (rebalancing).
  - Only ONE consumer in a group reads each partition — this enables parallel
    consumption without duplicates.

Sarama ConsumerGroupHandler Interface:

	This package implements the three methods that Sarama requires:
	- Setup:        called when the consumer is assigned partitions
	- Cleanup:      called when partitions are revoked (rebalance)
	- ConsumeClaim: called once per assigned partition; reads messages in a loop
*/
package consumer

import (
	"context"       // context.Context for cancellation and timeout propagation
	"encoding/json" // JSON deserialization of Kafka message values
	"log/slog"      // Structured logging
	"time"          // time.Now + time.Since for measuring processing latency

	"github.com/IBM/sarama" // Sarama: Go Kafka client library

	"github.com/cipheraxat/usage-billing-pipeline/internal/aggregator" // Step 3: validate + persist
	"github.com/cipheraxat/usage-billing-pipeline/internal/dedup"      // Step 2: idempotency check
	"github.com/cipheraxat/usage-billing-pipeline/internal/dlq"        // Dead-letter queue for failures
	"github.com/cipheraxat/usage-billing-pipeline/internal/metrics"    // Prometheus counters/histograms
	"github.com/cipheraxat/usage-billing-pipeline/internal/model"      // UsageEvent domain model
)

// Consumer wraps a Sarama consumer group and orchestrates the full
// processing pipeline: dedup → aggregate → DLQ for each message.
//
// Go learning note: Consumer holds references to its collaborators
// (dedup, aggregator, dlq) rather than creating them internally.
// This is dependency injection — it makes the struct testable and
// allows the composition root (main.go) to wire everything together.
type Consumer struct {
	group      sarama.ConsumerGroup   // Sarama consumer group client
	topic      string                 // Kafka topic to consume
	dedup      *dedup.Deduplicator    // Redis-based duplicate checker
	aggregator *aggregator.Aggregator // Validates and persists events
	dlq        *dlq.DLQ               // Dead-letter queue handler
	metrics    *metrics.Metrics       // Prometheus metrics
	// Go learning note: `ready` is a signalling channel. It's closed (not
	// sent to) when the consumer has been assigned partitions and is ready
	// to process messages. Closing a channel unblocks ALL readers — this is
	// the broadcast pattern in Go.
	ready chan struct{}
}

// Config holds the parameters needed to create a Kafka consumer group.
type Config struct {
	Brokers       []string // Kafka broker addresses
	Topic         string   // Topic to consume
	ConsumerGroup string   // Consumer group ID
}

// New creates a Kafka consumer group with round-robin partition assignment.
func New(cfg Config, d *dedup.Deduplicator, agg *aggregator.Aggregator, dlqHandler *dlq.DLQ, m *metrics.Metrics) (*Consumer, error) {
	sc := sarama.NewConfig()
	// Round-robin: distribute partitions evenly across consumers in the group.
	sc.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRoundRobin()}
	// Start from the oldest message if no committed offset exists.
	sc.Consumer.Offsets.Initial = sarama.OffsetOldest
	// Return consumer errors via the Errors() channel.
	sc.Consumer.Return.Errors = true

	// Go learning note: sarama.NewConsumerGroup creates the consumer group
	// client. It doesn't start consuming — that happens in Run().
	group, err := sarama.NewConsumerGroup(cfg.Brokers, cfg.ConsumerGroup, sc)
	if err != nil {
		return nil, err
	}

	return &Consumer{
		group:      group,
		topic:      cfg.Topic,
		dedup:      d,
		aggregator: agg,
		dlq:        dlqHandler,
		metrics:    m,
		ready:      make(chan struct{}),
	}, nil
}

// Run blocks until ctx is cancelled. It automatically handles rebalances.
// Go learning note: The for loop is intentional. group.Consume blocks until
// a rebalance occurs, then returns. We loop to re-join after rebalance.
func (c *Consumer) Run(ctx context.Context) error {
	for {
		// Go learning note: Consume blocks and calls our Setup, ConsumeClaim,
		// and Cleanup methods. When a rebalance occurs, it returns so we can
		// re-join. Passing `c` as the handler (third arg) works because Consumer
		// implements sarama.ConsumerGroupHandler.
		if err := c.group.Consume(ctx, []string{c.topic}, c); err != nil {
			slog.Error("consumer group error", "error", err)
		}
		// Check if the context was cancelled (shutdown signal).
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Reset the ready channel for the next session (after rebalance).
		c.ready = make(chan struct{})
	}
}

// Close shuts down the consumer group, committing final offsets.
func (c *Consumer) Close() error {
	return c.group.Close()
}

// --- sarama.ConsumerGroupHandler interface ---
// These three methods are called by Sarama during the consumer group lifecycle.

// Setup is called when the consumer has been assigned partitions.
// We close the ready channel to signal "we're ready" (broadcast pattern).
func (c *Consumer) Setup(sarama.ConsumerGroupSession) error {
	close(c.ready)
	return nil
}

// Cleanup is called when partitions are revoked during a rebalance.
func (c *Consumer) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

// ConsumeClaim reads messages from a single partition (claim).
// Sarama calls this once per assigned partition, in its own goroutine.
//
// Go learning note: `range claim.Messages()` reads from a channel.
// When the channel is closed (rebalance or shutdown), the loop exits.
func (c *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		c.processMessage(session.Context(), session, msg)
	}
	return nil
}

// processMessage is the core pipeline: deserialise → dedup → aggregate → DLQ.
// Each step either succeeds and moves to the next, or fails and sends to DLQ.
func (c *Consumer) processMessage(ctx context.Context, session sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) {
	// Measure end-to-end latency with defer.
	start := time.Now()
	defer func() {
		c.metrics.ProcessDuration.Observe(time.Since(start).Seconds())
	}()

	c.metrics.EventsConsumed.Inc()

	// Step 1: Deserialize the JSON message into a UsageEvent.
	var evt model.UsageEvent
	if err := json.Unmarshal(msg.Value, &evt); err != nil {
		// Can't parse → send to DLQ for manual investigation.
		c.dlq.Send(msg.Topic, msg.Partition, msg.Offset, msg.Key, msg.Value, err)
		// Go learning note: MarkMessage commits the offset so Kafka doesn't
		// redeliver this message. Even failed messages are marked because
		// they've been handled (sent to DLQ).
		session.MarkMessage(msg, "")
		return
	}

	// Step 2: Deduplicate via Redis idempotency key.
	// Uses SET NX (set-if-not-exists) to check if we've already processed this event.
	dup, err := c.dedup.IsDuplicate(ctx, evt.EventID)
	if err != nil {
		// If Redis is down, log the error but CONTINUE processing.
		// This trades potential duplicates for availability (a design choice).
		slog.Error("dedup check failed, processing anyway", "error", err, "event_id", evt.EventID)
	}
	if dup {
		c.metrics.EventsDeduplicated.Inc()
		c.metrics.DedupHits.Inc()
		session.MarkMessage(msg, "")
		return
	}

	// Step 3: Aggregate (transactional outbox).
	// This validates the event and persists it with the billing record update
	// in a single database transaction.
	if err := c.aggregator.Process(evt); err != nil {
		// Aggregation failed (e.g., validation error, DB error) → DLQ.
		c.dlq.Send(msg.Topic, msg.Partition, msg.Offset, msg.Key, msg.Value, err)
		session.MarkMessage(msg, "")
		return
	}

	// Success: mark the message as consumed.
	session.MarkMessage(msg, "")
}
