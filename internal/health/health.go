/*
Package health provides Kubernetes-compatible health and readiness endpoints.

Kubernetes uses two types of probes:
  - Liveness (/healthz): "Is the process alive?" If this fails, K8s restarts
    the pod. Our liveness always returns 200 — if the process is running, it's alive.
  - Readiness (/readyz): "Is the service ready to accept traffic?" Returns 200
    only when all components are initialised. K8s removes unready pods from the
    load balancer.

Go learning note: The ready flag uses sync/atomic.Bool for thread-safe access.
Multiple goroutines may read/write this concurrently (main goroutine sets it,
HTTP handlers read it), so we need atomic operations to avoid data races.
*/
package health

import (
	"context"       // context.Context for graceful Shutdown
	"encoding/json" // JSON response encoding
	"net/http"      // HTTP server and handlers
	"sync/atomic"   // atomic.Bool for thread-safe readiness flag
	"time"          // Timeouts for the HTTP server
)

// Server exposes /healthz (liveness) and /readyz (readiness) endpoints.
type Server struct {
	server *http.Server // The underlying HTTP server
	// Go learning note: atomic.Bool is safe for concurrent access without a mutex.
	// It's perfect for flags that are set by one goroutine and read by many.
	ready atomic.Bool // Thread-safe readiness flag
}

// NewServer creates a health check HTTP server on the given address.
func NewServer(addr string) *Server {
	s := &Server{}
	mux := http.NewServeMux()
	// Go learning note: HandleFunc registers a function as an HTTP handler.
	// The method expressions s.healthz and s.readyz are closures that capture `s`.
	mux.HandleFunc("/healthz", s.healthz)
	mux.HandleFunc("/readyz", s.readyz)

	s.server = &http.Server{
		Addr:         addr,
		Handler:      mux,
		ReadTimeout:  3 * time.Second, // Prevent slow-loris attacks
		WriteTimeout: 3 * time.Second, // Prevent indefinite writes
	}
	return s
}

// SetReady updates the readiness flag (called from main during startup/shutdown).
func (s *Server) SetReady(v bool) { s.ready.Store(v) }

// ListenAndServe starts the HTTP server (blocks until server is shut down).
func (s *Server) ListenAndServe() error { return s.server.ListenAndServe() }

// Shutdown gracefully stops the HTTP server.
func (s *Server) Shutdown(ctx context.Context) error { return s.server.Shutdown(ctx) }

// healthz is the liveness probe handler. Always returns 200 OK.
func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

// readyz is the readiness probe handler. Returns 200 if ready, 503 if not.
func (s *Server) readyz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if s.ready.Load() {
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ready"})
	} else {
		// 503 Service Unavailable tells Kubernetes to remove this pod
		// from the load balancer until it becomes ready.
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "not ready"})
	}
}
