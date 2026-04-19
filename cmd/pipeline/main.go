/*
Package main is the entry point for the usage-billing-pipeline.

This service consumes usage events from Apache Kafka, deduplicates them using
Redis, aggregates them into billing records in PostgreSQL (using the
transactional outbox pattern), and handles failures via a dead-letter queue.
A periodic reconciler cross-checks raw event counts against aggregated totals
to detect any drift.

Architecture: Kafka → Consumer → Dedup (Redis) → Aggregator (Postgres + Outbox) → DLQ (failures)

Go learning note: Like the instrumentation-service, this is a `package main`
with a `func main()`. All dependencies are wired together manually — this is
the "composition root" pattern common in Go.
*/
package main

import (
	// --- Standard library imports ---
	"context"   // context.Context for cancellation propagation across goroutines
	"log/slog"  // slog is Go 1.21+'s structured logging package
	"net/http"  // net/http for the metrics and health HTTP servers
	"os"        // os.Exit and os.Signal for shutdown handling
	"os/signal" // os/signal registers the process to receive OS signals
	"syscall"   // syscall.SIGINT and SIGTERM for graceful shutdown triggers
	"time"      // time.Second for timeout durations

	// --- Third-party imports ---
	"github.com/IBM/sarama"                                   // sarama is the Go Kafka client library (used here for the DLQ producer)
	"github.com/prometheus/client_golang/prometheus/promhttp" // promhttp serves Prometheus metrics at /metrics
	"github.com/redis/go-redis/v9"                            // go-redis is the most popular Redis client for Go

	// --- Internal imports (our own packages) ---
	"github.com/cipheraxat/usage-billing-pipeline/internal/aggregator" // validates and persists usage events with transactional outbox
	"github.com/cipheraxat/usage-billing-pipeline/internal/config"     // configuration from environment variables
	"github.com/cipheraxat/usage-billing-pipeline/internal/consumer"   // Kafka consumer group that orchestrates the pipeline
	"github.com/cipheraxat/usage-billing-pipeline/internal/dedup"      // Redis-based deduplication using SET NX
	"github.com/cipheraxat/usage-billing-pipeline/internal/dlq"        // dead-letter queue for failed messages
	"github.com/cipheraxat/usage-billing-pipeline/internal/health"     // /healthz and /readyz endpoints
	"github.com/cipheraxat/usage-billing-pipeline/internal/metrics"    // Prometheus metric definitions
	"github.com/cipheraxat/usage-billing-pipeline/internal/reconciler" // periodic reconciliation of raw vs aggregated counts
	"github.com/cipheraxat/usage-billing-pipeline/internal/storage"    // PostgreSQL storage with transactional outbox
)

// main wires together all pipeline components and manages their lifecycle.
func main() {
	// Set up structured JSON logging as the global default.
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	// Load configuration from environment variables.
	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	// --- dependencies ---
	// Create Prometheus metrics — shared across all components.
	m := metrics.New()

	// Open PostgreSQL connection pool for storing events and billing records.
	store, err := storage.NewPostgres(cfg.Postgres)
	if err != nil {
		slog.Error("failed to connect to postgres", "error", err)
		os.Exit(1)
	}
	// Go learning note: defer runs when main() returns — this ensures the
	// database connection pool is properly closed on shutdown.
	defer store.Close()

	// Create a Redis client for deduplication.
	// Go learning note: redis.NewClient creates a connection pool (not a
	// single connection). The pool automatically manages connections.
	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.Redis.Addr,     // Redis server address, e.g., "localhost:6379"
		Password: cfg.Redis.Password, // Empty string means no authentication
		DB:       cfg.Redis.DB,       // Redis database number (0-15)
	})
	defer rdb.Close()

	// Verify Redis connectivity immediately rather than failing on first use.
	// Go learning note: context.Background() returns a non-nil, empty context.
	// It's used as the "root" context when there's no parent context available.
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		slog.Error("failed to connect to redis", "error", err)
		os.Exit(1)
	}

	// Create a Kafka producer dedicated to the Dead-Letter Queue (DLQ).
	// Failed messages are republished to a separate DLQ topic for analysis.
	sc := sarama.NewConfig()
	sc.Producer.Return.Successes = true          // Required for SyncProducer
	sc.Producer.RequiredAcks = sarama.WaitForAll // Strongest durability guarantee
	dlqProducer, err := sarama.NewSyncProducer(cfg.Kafka.Brokers, sc)
	if err != nil {
		slog.Error("failed to create DLQ producer", "error", err)
		os.Exit(1)
	}
	defer dlqProducer.Close()

	// Wire the processing pipeline components:
	// Consumer → Dedup → Aggregator (with outbox) → DLQ (on failure)
	deduper := dedup.New(rdb, cfg.Redis.DedupTTL)                    // Redis SET NX deduplication
	agg := aggregator.New(store, m)                                  // Validates and persists events
	dlqHandler := dlq.New(dlqProducer, cfg.Kafka.DLQTopic, store, m) // Handles failed messages
	recon := reconciler.New(store, m, cfg.Reconciler.Interval)       // Periodic data integrity checks

	// Create the Kafka consumer group — this is the main processing loop.
	cons, err := consumer.New(consumer.Config{
		Brokers:       cfg.Kafka.Brokers,
		Topic:         cfg.Kafka.Topic,
		ConsumerGroup: cfg.Kafka.ConsumerGroup,
	}, deduper, agg, dlqHandler, m)
	if err != nil {
		slog.Error("failed to create consumer", "error", err)
		os.Exit(1)
	}

	// --- health + readiness ---
	// Health and readiness endpoints for Kubernetes probes:
	// - /healthz: "Is the process alive?" (liveness probe)
	// - /readyz: "Is the service ready to accept traffic?" (readiness probe)
	healthSrv := health.NewServer(cfg.Health.Addr)
	go func() {
		slog.Info("starting health server", "addr", cfg.Health.Addr)
		if err := healthSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("health server error", "error", err)
		}
	}()

	// --- metrics ---
	// Separate HTTP server for Prometheus metric scraping.
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.Handler())
	metricsSrv := &http.Server{Addr: cfg.Metrics.Addr, Handler: metricsMux}
	go func() {
		slog.Info("starting metrics server", "addr", cfg.Metrics.Addr)
		if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("metrics server error", "error", err)
		}
	}()

	// --- reconciler ---
	// Start the periodic reconciler in a background goroutine.
	// It checks data integrity every cfg.Reconciler.Interval.
	recon.Start()

	// --- consumer ---
	// Create a cancellable context for the Kafka consumer.
	// Go learning note: context.WithCancel returns a derived context and a
	// cancel function. When cancel() is called, ctx.Done() is closed, which
	// signals all goroutines using this context to stop.
	ctx, cancel := context.WithCancel(context.Background())
	// Mark the service as ready AFTER all components are initialised.
	healthSrv.SetReady(true)

	// Launch the Kafka consumer in a background goroutine.
	// cons.Run blocks until ctx is cancelled (during shutdown).
	go func() {
		slog.Info("starting kafka consumer", "topic", cfg.Kafka.Topic, "group", cfg.Kafka.ConsumerGroup)
		if err := cons.Run(ctx); err != nil && err != context.Canceled {
			slog.Error("consumer error", "error", err)
		}
	}()

	// --- graceful shutdown: drain in-flight messages ---
	// Go learning note: This is the same shutdown pattern used in the
	// instrumentation-service. We create a buffered channel, register for
	// OS signals, and block on the channel until a signal arrives.
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	// Block here until SIGINT or SIGTERM is received.
	<-quit
	slog.Info("shutting down… draining in-flight messages")

	// Mark the service as not ready so Kubernetes stops sending traffic.
	healthSrv.SetReady(false)
	// Cancel the consumer context — this causes cons.Run to exit gracefully.
	cancel() // stop consumer

	// Create a shutdown deadline — if shutdown takes longer than 15 seconds,
	// force-terminate. 15s is generous to allow in-flight Kafka messages to
	// finish processing.
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutCancel()

	// Stop components in dependency order: reconciler first, then consumer,
	// then HTTP servers. The deferred calls (store.Close, rdb.Close, etc.)
	// run after main returns.
	recon.Stop()
	_ = cons.Close()
	_ = healthSrv.Shutdown(shutCtx)
	_ = metricsSrv.Shutdown(shutCtx)

	slog.Info("shutdown complete")
}
