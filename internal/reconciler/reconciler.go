/*
Package reconciler periodically cross-checks raw event counts against
aggregated billing totals to detect drift.

WHY reconciliation matters: In a distributed pipeline, events can be lost,
duplicated, or miscounted. The reconciler compares:
  - Raw count: how many events are in the usage_events table
  - Aggregated count: sum of record_count in the billing_records table

If these numbers don't match, something went wrong. The drift is reported
via a Prometheus gauge, enabling alerting dashboards.

This follows the "trust but verify" principle — even with deduplication,
transactional outbox, and idempotent inserts, we still periodically verify
data integrity.
*/
package reconciler

import (
	"fmt"      // fmt.Sprintf for period string formatting
	"log/slog" // Structured logging
	"math"     // math.Abs for absolute drift value
	"sync"     // sync.WaitGroup for goroutine lifecycle management
	"time"     // time.NewTicker for periodic execution

	"github.com/cipheraxat/usage-billing-pipeline/internal/metrics" // ReconciliationDrift gauge
)

// Store provides the reconciliation check query.
// Returns (raw event count, aggregated record count) for a billing period.
type Store interface {
	ReconciliationCheck(period string) (rawCount, aggCount int64, err error)
}

// Reconciler periodically cross-checks raw event counts against
// aggregated billing totals to detect drift.
type Reconciler struct {
	store    Store            // Database access for count queries
	metrics  *metrics.Metrics // Prometheus gauge for drift reporting
	interval time.Duration    // How often to run (e.g., every 60 minutes)
	// Go learning note: `done` + `wg` is the standard Go pattern for a
	// stoppable background worker. `done` signals the goroutine to stop,
	// `wg` lets Stop() wait until the goroutine actually exits.
	done chan struct{}
	wg   sync.WaitGroup
}

// New creates a Reconciler with the given store, metrics, and check interval.
func New(store Store, m *metrics.Metrics, interval time.Duration) *Reconciler {
	return &Reconciler{
		store:    store,
		metrics:  m,
		interval: interval,
		done:     make(chan struct{}),
	}
}

// Start launches the periodic reconciliation goroutine.
func (r *Reconciler) Start() {
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		ticker := time.NewTicker(r.interval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				r.run()
			case <-r.done:
				return
			}
		}
	}()
}

// Stop signals the reconciler to stop and waits for it to finish.
func (r *Reconciler) Stop() {
	close(r.done)
	r.wg.Wait()
}

// run performs one reconciliation check for the current and previous months.
func (r *Reconciler) run() {
	// Check the current and previous month to catch recent drift.
	now := time.Now()
	periods := []string{
		fmt.Sprintf("%d-%02d", now.Year(), now.Month()),
	}
	// Also check the previous month. Using AddDate handles the January→December
	// year boundary correctly (e.g., Jan 2025 → Dec 2024).
	prev := now.AddDate(0, -1, 0)
	periods = append(periods, fmt.Sprintf("%d-%02d", prev.Year(), prev.Month()))

	for _, period := range periods {
		// Query: "how many raw events vs how many aggregated records?"
		raw, agg, err := r.store.ReconciliationCheck(period)
		if err != nil {
			slog.Error("reconciliation check failed", "period", period, "error", err)
			continue
		}

		// math.Abs gives the absolute difference (drift can be positive or negative).
		drift := math.Abs(float64(raw - agg))
		// Set the Prometheus gauge — dashboards alert when drift > 0.
		r.metrics.ReconciliationDrift.Set(drift)
		r.metrics.ReconciliationRuns.Inc()

		if drift > 0 {
			// Drift detected! This means data integrity is compromised.
			slog.Warn("reconciliation drift detected",
				"period", period,
				"raw_count", raw,
				"agg_count", agg,
				"drift", drift,
			)
		} else {
			slog.Info("reconciliation passed", "period", period, "count", raw)
		}
	}
}
