/*
Package dedup implements Redis-based event deduplication using SET NX.

Idempotency is critical in message processing pipelines because Kafka
guarantees "at-least-once" delivery: messages may be delivered more than
once (e.g., after a consumer crash and rebalance). The deduplicator ensures
that duplicate messages are safely skipped.

How it works:
  - For each event, we try to SET the event_id as a Redis key with a TTL.
  - Redis SET NX ("set if not exists") returns true if the key was NEW.
  - If the key already exists, the event is a duplicate.
  - The TTL ensures keys don't grow forever (e.g., 24h).

Go learning note: This package has a single responsibility — deduplication.
It depends only on a Redis client and a TTL, making it easy to test and reuse.
*/
package dedup

import (
	"context" // context.Context for cancellation/timeout propagation to Redis
	"fmt"     // fmt.Errorf for error wrapping
	"time"    // time.Duration for the dedup key TTL

	"github.com/redis/go-redis/v9" // go-redis v9 — the most popular Go Redis client
)

// Deduplicator uses Redis SET NX with a TTL to implement idempotency keys.
// If the key already exists, the event is a duplicate.
//
// Go learning note: The struct name starts with a capital letter, making it
// "exported" (public). The fields are lowercase, making them unexported
// (private to this package). This is Go's encapsulation mechanism.
type Deduplicator struct {
	client *redis.Client // Redis connection pool
	ttl    time.Duration // How long to keep dedup keys (e.g., 24h)
	prefix string        // Key prefix, e.g., "dedup:" to namespace our keys
}

// New creates a Deduplicator with the given Redis client and TTL.
func New(client *redis.Client, ttl time.Duration) *Deduplicator {
	return &Deduplicator{
		client: client,
		ttl:    ttl,
		prefix: "dedup:", // All keys will be "dedup:<eventID>"
	}
}

// IsDuplicate returns true if eventID has been seen within the TTL window.
//
// Go learning note: The method takes a context.Context as the first parameter.
// This is a Go convention: context is always the first parameter, and it
// allows the caller to set timeouts or cancel the Redis call.
func (d *Deduplicator) IsDuplicate(ctx context.Context, eventID string) (bool, error) {
	key := d.prefix + eventID
	// SetNX = "SET if Not eXists". Atomically:
	// - If key doesn't exist: set it with TTL, return true ("was set")
	// - If key exists: do nothing, return false ("was NOT set")
	set, err := d.client.SetNX(ctx, key, 1, d.ttl).Result()
	if err != nil {
		return false, fmt.Errorf("redis SETNX: %w", err)
	}
	// SetNX returns true if the key was set (i.e. this is a NEW event).
	// We invert it: !set means "was not set" = "key existed" = "duplicate".
	return !set, nil
}
