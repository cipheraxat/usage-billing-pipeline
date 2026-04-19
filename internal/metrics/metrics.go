/*
Package metrics defines all Prometheus metrics for the billing pipeline.

Centralising metrics here ensures consistent naming conventions and provides
a single place to see all observability signals. The Metrics struct is created
once in main() and passed to every component via dependency injection.

Metric naming convention: billing_<subsystem>_<metric>_<unit>
*/
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"          // Core Prometheus types: Counter, Gauge, Histogram
	"github.com/prometheus/client_golang/prometheus/promauto" // promauto auto-registers metrics with the global registry
)

// Metrics holds all Prometheus instruments for the billing pipeline.
type Metrics struct {
	EventsConsumed      prometheus.Counter   // Raw events read from Kafka
	EventsDeduplicated  prometheus.Counter   // Events skipped because they were duplicates
	EventsAggregated    prometheus.Counter   // Events successfully aggregated into billing records
	EventsDLQ           prometheus.Counter   // Events sent to the dead-letter queue
	ProcessDuration     prometheus.Histogram // End-to-end processing time per event
	DedupHits           prometheus.Counter   // Redis dedup cache hits (duplicate detections)
	ReconciliationDrift prometheus.Gauge     // Difference between raw and aggregated counts (should be 0)
	ReconciliationRuns  prometheus.Counter   // Number of reconciliation job executions
	OutboxPublished     prometheus.Counter   // Outbox entries published downstream
	ConsumerLag         prometheus.Gauge     // Estimated Kafka consumer lag in messages
	ValidationErrors    prometheus.Counter   // Events that failed validation
}

// New creates and registers all billing pipeline Prometheus metrics.
func New() *Metrics {
	return &Metrics{
		EventsConsumed: promauto.NewCounter(prometheus.CounterOpts{
			Name: "billing_events_consumed_total",
			Help: "Total raw usage events consumed from Kafka",
		}),
		EventsDeduplicated: promauto.NewCounter(prometheus.CounterOpts{
			Name: "billing_events_deduplicated_total",
			Help: "Events skipped as duplicates",
		}),
		EventsAggregated: promauto.NewCounter(prometheus.CounterOpts{
			Name: "billing_events_aggregated_total",
			Help: "Events successfully aggregated into billing records",
		}),
		EventsDLQ: promauto.NewCounter(prometheus.CounterOpts{
			Name: "billing_events_dlq_total",
			Help: "Events sent to the dead-letter queue",
		}),
		ProcessDuration: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "billing_process_duration_seconds",
			Help:    "Time to process a single event end-to-end",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1},
		}),
		DedupHits: promauto.NewCounter(prometheus.CounterOpts{
			Name: "billing_dedup_hits_total",
			Help: "Redis dedup cache hits",
		}),
		ReconciliationDrift: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "billing_reconciliation_drift",
			Help: "Absolute difference between raw event count and aggregated total (should be 0)",
		}),
		ReconciliationRuns: promauto.NewCounter(prometheus.CounterOpts{
			Name: "billing_reconciliation_runs_total",
			Help: "Number of reconciliation job executions",
		}),
		OutboxPublished: promauto.NewCounter(prometheus.CounterOpts{
			Name: "billing_outbox_published_total",
			Help: "Outbox entries published downstream",
		}),
		ConsumerLag: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "billing_consumer_lag",
			Help: "Estimated consumer lag in messages",
		}),
		ValidationErrors: promauto.NewCounter(prometheus.CounterOpts{
			Name: "billing_validation_errors_total",
			Help: "Events that failed validation",
		}),
	}
}
