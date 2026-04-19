// Package consumer tests verify the model validation that the consumer depends on.
// Full integration tests (with Kafka + Redis + Postgres) use testcontainers-go.
package consumer

import (
	"testing"

	"github.com/cipheraxat/usage-billing-pipeline/internal/model"
)

// TestProcessMessage_ValidEvent verifies that a well-formed event passes validation.
func TestProcessMessage_ValidEvent(t *testing.T) {
	// Integration tests use testcontainers-go for Kafka + Redis + Postgres.
	// This unit test verifies the model validation the consumer depends on.
	evt := model.UsageEvent{
		EventID:   "evt-1",
		UserID:    "user-1",
		EventType: "api_call",
		Quantity:  5,
		Timestamp: 1700000000000,
	}
	if err := evt.Validate(); err != nil {
		t.Fatalf("valid event should not fail validation: %v", err)
	}
}

// TestProcessMessage_InvalidEvent uses table-driven tests to verify that
// invalid events are correctly rejected by Validate().
//
// Go learning note: Table-driven tests use a slice of test cases and
// t.Run() for subtests. This pattern is THE standard way to write tests
// in Go. Each subtest runs independently and reports its own pass/fail.
func TestProcessMessage_InvalidEvent(t *testing.T) {
	tests := []struct {
		name string           // Descriptive name shown in test output
		evt  model.UsageEvent // The event under test
	}{
		{name: "missing event_id", evt: model.UsageEvent{UserID: "u", EventType: "x", Quantity: 1, Timestamp: 1}},
		{name: "missing user_id", evt: model.UsageEvent{EventID: "e", EventType: "x", Quantity: 1, Timestamp: 1}},
		{name: "missing event_type", evt: model.UsageEvent{EventID: "e", UserID: "u", Quantity: 1, Timestamp: 1}},
		{name: "zero quantity", evt: model.UsageEvent{EventID: "e", UserID: "u", EventType: "x", Quantity: 0, Timestamp: 1}},
	}
	for _, tt := range tests {
		// Go learning note: t.Run creates a subtest. The test name appears
		// in output like: TestProcessMessage_InvalidEvent/missing_event_id
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.evt.Validate(); err == nil {
				t.Error("expected validation error")
			}
		})
	}
}
