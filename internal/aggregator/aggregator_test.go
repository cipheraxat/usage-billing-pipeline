// Package aggregator tests use a mock store to verify validation and persistence logic.
package aggregator

import (
	"errors"  // errors.New for creating test error values
	"testing" // Go's built-in testing framework

	"github.com/cipheraxat/usage-billing-pipeline/internal/metrics" // Real metrics (used by Aggregator)
	"github.com/cipheraxat/usage-billing-pipeline/internal/model"   // UsageEvent domain type
)

// mockStore is a test double that implements the Store interface.
// Go learning note: This mock satisfies the Store interface because it has
// an InsertEventAndAggregate method with the correct signature. Go interfaces
// are satisfied implicitly — no "implements" keyword needed.
type mockStore struct {
	events []model.UsageEvent // Records all persisted events (for assertions)
	err    error              // If set, InsertEventAndAggregate returns this error
}

// InsertEventAndAggregate is the mock implementation. It either records the
// event or returns the pre-configured error.
func (m *mockStore) InsertEventAndAggregate(evt model.UsageEvent) error {
	if m.err != nil {
		return m.err
	}
	m.events = append(m.events, evt)
	return nil
}

// TestAggregator_Process_TableDriven tests the full validation-and-persist flow.
// Go learning note: This table-driven test covers all code paths:
// - Valid event → stored successfully
// - Various validation failures → error returned
// - Store error → error propagated
func TestAggregator_Process_TableDriven(t *testing.T) {
	tests := []struct {
		name     string           // Descriptive name for subtest output
		event    model.UsageEvent // The event under test
		storeErr error            // Error the mock store should return (nil = success)
		wantErr  bool             // Whether Process() should return an error
	}{
		{
			name: "valid event is aggregated",
			event: model.UsageEvent{
				EventID: "evt-1", UserID: "user-1",
				EventType: "api_call", Quantity: 1, Timestamp: 1700000000000,
			},
			wantErr: false,
		},
		{
			name: "missing event_id fails validation",
			event: model.UsageEvent{
				UserID: "user-1", EventType: "api_call", Quantity: 1, Timestamp: 1700000000000,
			},
			wantErr: true,
		},
		{
			name: "missing user_id fails validation",
			event: model.UsageEvent{
				EventID: "evt-2", EventType: "api_call", Quantity: 1, Timestamp: 1700000000000,
			},
			wantErr: true,
		},
		{
			name: "zero quantity fails validation",
			event: model.UsageEvent{
				EventID: "evt-3", UserID: "user-1", EventType: "api_call", Quantity: 0, Timestamp: 1700000000000,
			},
			wantErr: true,
		},
		{
			name: "store error propagates",
			event: model.UsageEvent{
				EventID: "evt-4", UserID: "user-1",
				EventType: "api_call", Quantity: 5, Timestamp: 1700000000000,
			},
			storeErr: errors.New("db down"),
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create a fresh mock for each subtest (isolation).
			store := &mockStore{err: tt.storeErr}
			agg := New(store, metrics.New())

			err := agg.Process(tt.event)
			if (err != nil) != tt.wantErr {
				t.Errorf("Process() error = %v, wantErr = %v", err, tt.wantErr)
			}

			// If no error expected and store didn't fail, verify the event was recorded.
			if !tt.wantErr && tt.storeErr == nil && len(store.events) != 1 {
				t.Errorf("expected 1 stored event, got %d", len(store.events))
			}
		})
	}
}
