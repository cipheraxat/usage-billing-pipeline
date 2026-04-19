/*
Package config loads all pipeline configuration from environment variables.

Follows the 12-Factor App methodology: all configuration comes from the
environment, not from config files. Each variable has a sensible default
for local development.

Go learning note: This is the same pattern used in the instrumentation-service.
Duplicating the config package between services is intentional — each service
owns its own configuration schema, even though the pattern is the same.
*/
package config

import (
	"fmt"     // fmt.Errorf for error wrapping with context
	"os"      // os.Getenv reads environment variables
	"strconv" // strconv.Atoi converts string → int
	"strings" // strings.Split breaks comma-separated broker lists
	"time"    // time.Duration for intervals and TTLs
)

// Config is the root configuration struct for the billing pipeline.
type Config struct {
	Kafka      KafkaConfig      // Kafka consumer and DLQ producer settings
	Postgres   PostgresConfig   // PostgreSQL connection settings
	Redis      RedisConfig      // Redis connection + dedup TTL settings
	Health     HealthConfig     // Health/readiness HTTP endpoint settings
	Metrics    MetricsConfig    // Prometheus metrics endpoint settings
	Reconciler ReconcilerConfig // How often the reconciler runs
}

// KafkaConfig configures the Kafka consumer group and DLQ producer.
type KafkaConfig struct {
	Brokers       []string // Kafka broker addresses, e.g., ["kafka:9092"]
	Topic         string   // The topic to consume usage events from
	DLQTopic      string   // The dead-letter queue topic for failed messages
	ConsumerGroup string   // Kafka consumer group ID (enables parallel consumption)
}

// PostgresConfig holds the PostgreSQL connection string.
type PostgresConfig struct {
	DSN string // Data Source Name, e.g., "postgres://user:pass@host:5432/billing"
}

// RedisConfig configures the Redis client for deduplication.
type RedisConfig struct {
	Addr     string        // Redis server address, e.g., "localhost:6379"
	Password string        // Redis password (empty for no auth)
	DB       int           // Redis database number (0-15)
	DedupTTL time.Duration // How long dedup keys are retained (e.g., 24h)
}

// HealthConfig configures the health check HTTP server.
type HealthConfig struct {
	Addr string // TCP address for health endpoints, e.g., ":8081"
}

// MetricsConfig configures the Prometheus metrics HTTP server.
type MetricsConfig struct {
	Addr string // TCP address for the metrics endpoint, e.g., ":2112"
}

// ReconcilerConfig controls the periodic reconciliation job.
type ReconcilerConfig struct {
	Interval time.Duration // How often to run the reconciliation check
}

// Load reads all configuration from environment variables.
// Returns an error if any numeric value is invalid.
func Load() (*Config, error) {
	// Parse Redis database number from environment.
	redisDB, err := strconv.Atoi(getEnv("REDIS_DB", "0"))
	if err != nil {
		// Go learning note: %w wraps the original error, preserving the chain
		// for errors.Is() and errors.As() inspection.
		return nil, fmt.Errorf("invalid REDIS_DB: %w", err)
	}

	// Dedup TTL in seconds — how long to remember seen event IDs.
	// Default 86400 seconds = 24 hours.
	dedupTTLSec, err := strconv.Atoi(getEnv("REDIS_DEDUP_TTL_SEC", "86400"))
	if err != nil {
		return nil, fmt.Errorf("invalid REDIS_DEDUP_TTL_SEC: %w", err)
	}

	// Reconciler interval in minutes — how often to check data integrity.
	reconcileMin, err := strconv.Atoi(getEnv("RECONCILER_INTERVAL_MIN", "60"))
	if err != nil {
		return nil, fmt.Errorf("invalid RECONCILER_INTERVAL_MIN: %w", err)
	}

	return &Config{
		Kafka: KafkaConfig{
			Brokers:       strings.Split(getEnv("KAFKA_BROKERS", "localhost:9092"), ","),
			Topic:         getEnv("KAFKA_TOPIC", "usage-events"),
			DLQTopic:      getEnv("KAFKA_DLQ_TOPIC", "usage-events-dlq"),
			ConsumerGroup: getEnv("KAFKA_CONSUMER_GROUP", "billing-pipeline"),
		},
		Postgres: PostgresConfig{
			DSN: getEnv("POSTGRES_DSN", "postgres://postgres:postgres@localhost:5432/billing?sslmode=require"),
		},
		Redis: RedisConfig{
			Addr:     getEnv("REDIS_ADDR", "localhost:6379"),
			Password: getEnv("REDIS_PASSWORD", ""),
			DB:       redisDB,
			DedupTTL: time.Duration(dedupTTLSec) * time.Second,
		},
		Health: HealthConfig{
			Addr: getEnv("HEALTH_ADDR", ":8081"),
		},
		Metrics: MetricsConfig{
			Addr: getEnv("METRICS_ADDR", ":2112"),
		},
		Reconciler: ReconcilerConfig{
			Interval: time.Duration(reconcileMin) * time.Minute,
		},
	}, nil
}

// getEnv reads an environment variable, returning fallback if unset or empty.
func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
