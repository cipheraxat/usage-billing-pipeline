/*
Package dlq implements a dead-letter queue for failed messages.

A Dead-Letter Queue (DLQ) is a separate destination for messages that can't be
processed successfully. Instead of losing failed messages or blocking the
pipeline, they're sent to the DLQ for later investigation and reprocessing.

This DLQ handler does two things:
 1. Publishes the failed message to a separate Kafka DLQ topic
 2. Persists the failure details to PostgreSQL for auditing

Kafka message headers carry metadata about the failure (reason, original
topic/partition/offset) so operators can trace exactly which message failed
and why.
*/
package dlq

import (
	"fmt"      // fmt.Sprintf for formatting integers as strings in headers
	"log/slog" // Structured logging for alerting on DLQ events

	"github.com/IBM/sarama"                                         // Sarama Kafka client
	"github.com/cipheraxat/usage-billing-pipeline/internal/metrics" // Prometheus DLQ counter
)

// Store persists DLQ records for later analysis.
// Go learning note: Like the aggregator, the DLQ depends on an interface
// rather than a concrete Postgres type. This allows testing with a mock.
type Store interface {
	InsertDLQ(topic string, partition int32, offset int64, key, value []byte, errMsg string) error
}

// DLQ sends poisoned messages to a dead-letter Kafka topic and persists
// them to the database for alerting and manual inspection.
type DLQ struct {
	producer sarama.SyncProducer // Kafka producer for the DLQ topic
	topic    string              // DLQ topic name, e.g., "usage-events.dlq"
	store    Store               // Database persistence for audit trail
	metrics  *metrics.Metrics    // Prometheus counter for DLQ events
}

// New creates a DLQ handler with a Kafka producer, topic name, DB store, and metrics.
func New(producer sarama.SyncProducer, topic string, store Store, m *metrics.Metrics) *DLQ {
	return &DLQ{
		producer: producer,
		topic:    topic,
		store:    store,
		metrics:  m,
	}
}

// Send publishes the failed message to the DLQ Kafka topic with diagnostic
// headers, then persists it to the database for auditing.
//
// Go learning note: This method doesn't return an error. DLQ failures are
// logged but don't propagate up — because if the DLQ itself fails, there's
// nowhere else to send the error. This is a pragmatic design choice.
func (d *DLQ) Send(origTopic string, partition int32, offset int64, key, value []byte, reason error) {
	// Build the Kafka message with diagnostic headers.
	// Go learning note: Kafka record headers are key-value byte pairs attached
	// to messages. They carry metadata without modifying the message payload.
	msg := &sarama.ProducerMessage{
		Topic: d.topic,
		Key:   sarama.ByteEncoder(key),
		Value: sarama.ByteEncoder(value),
		Headers: []sarama.RecordHeader{
			{Key: []byte("dlq.reason"), Value: []byte(reason.Error())},
			{Key: []byte("dlq.original_topic"), Value: []byte(origTopic)},
			{Key: []byte("dlq.original_partition"), Value: []byte(fmt.Sprintf("%d", partition))},
			{Key: []byte("dlq.original_offset"), Value: []byte(fmt.Sprintf("%d", offset))},
		},
	}

	// Publish to DLQ Kafka topic.
	if _, _, err := d.producer.SendMessage(msg); err != nil {
		slog.Error("failed to publish to DLQ topic", "error", err, "offset", offset)
	}

	// Also persist to PostgreSQL for audit trail and manual investigation.
	if err := d.store.InsertDLQ(origTopic, partition, offset, key, value, reason.Error()); err != nil {
		slog.Error("failed to persist DLQ record", "error", err, "offset", offset)
	}

	// Increment the Prometheus DLQ counter for alerting dashboards.
	d.metrics.EventsDLQ.Inc()
	slog.Warn("event sent to DLQ",
		"original_topic", origTopic,
		"partition", partition,
		"offset", offset,
		"reason", reason.Error(),
	)
}
