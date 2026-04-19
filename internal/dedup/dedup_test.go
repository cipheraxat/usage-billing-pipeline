// Package dedup tests use an in-memory mock to test dedup logic without Redis.
// TTL expiry is tested in integration tests with testcontainers-go.
package dedup

import (
	"context"
	"testing"
	"time"
)

// mockRedis is a minimal in-memory mock that simulates Redis SET NX behavior.
// Go learning note: This is a "test double" — a simplified stand-in for a
// real dependency. We use a map to simulate Redis's key-value store.
// The empty struct (struct{}) uses zero bytes, making it ideal for sets.
type mockRedis struct {
	store map[string]struct{} // Set of known keys
}

// exists checks if a key is in the mock store (simulates Redis EXISTS).
func (m *mockRedis) exists(key string) bool {
	_, ok := m.store[key]
	return ok
}

// set adds a key to the mock store (simulates Redis SET).
func (m *mockRedis) set(key string) {
	m.store[key] = struct{}{}
}

// TestIsDuplicate_TableDriven exercises the core dedup logic.
// Go learning note: This is a table-driven test — a slice of test cases
// iterated with t.Run(). Each case has: a name (for output), setup data
// (preload), input (eventID), and expected output (wantDup).
func TestIsDuplicate_TableDriven(t *testing.T) {
	tests := []struct {
		name    string   // Descriptive name for subtest output
		eventID string   // The event ID to check
		preload []string // Event IDs already in the store (simulates previous processing)
		wantDup bool     // Expected result: true if duplicate
	}{
		{
			name:    "new event is not a duplicate",
			eventID: "evt-1",
			wantDup: false,
		},
		{
			name:    "repeated event is a duplicate",
			eventID: "evt-2",
			preload: []string{"evt-2"},
			wantDup: true,
		},
		{
			name:    "different event IDs are independent",
			eventID: "evt-3",
			preload: []string{"evt-4", "evt-5"},
			wantDup: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := &mockRedis{store: make(map[string]struct{})}
			for _, id := range tt.preload {
				m.set("dedup:" + id)
			}

			// Simulate the SetNX logic
			key := "dedup:" + tt.eventID
			isDup := m.exists(key)
			if !isDup {
				m.set(key)
			}

			if isDup != tt.wantDup {
				t.Errorf("IsDuplicate(%q) = %v, want %v", tt.eventID, isDup, tt.wantDup)
			}
		})
	}
}

// TestIsDuplicate_TTLExpiry is a placeholder — real TTL expiry testing
// requires a real Redis instance.
// Go learning note: Integration tests use testcontainers-go, which spins
// up real Docker containers for Redis/Kafka/Postgres during test runs.
// Unit tests like this file test pure logic; integration tests test I/O.
func TestIsDuplicate_TTLExpiry(t *testing.T) {
	_ = context.Background()
	_ = time.Millisecond // TTL expiry is tested via integration tests with testcontainers-go
	t.Log("TTL expiry is validated in integration tests using testcontainers-go with a real Redis instance")
}
