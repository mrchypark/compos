package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"
)

// A closed connection does not imply its handler has stopped using the DB.
type requestGate struct {
	next     http.Handler
	mu       sync.Mutex
	draining bool
	active   sync.WaitGroup
}

func (g *requestGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	if g.draining {
		g.mu.Unlock()
		http.Error(w, "server shutting down", http.StatusServiceUnavailable)
		return
	}
	g.active.Add(1)
	g.mu.Unlock()
	defer g.active.Done()
	g.next.ServeHTTP(w, r)
}

func (g *requestGate) stopAdmission() {
	g.mu.Lock()
	g.draining = true
	g.mu.Unlock()
}

func serveUntilDrained(shutdown context.Context, listener net.Listener, handler http.Handler, grace time.Duration) error {
	gate := &requestGate{next: handler}
	srv := &http.Server{Handler: gate, ReadHeaderTimeout: 5 * time.Second}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(listener) }()
	var serveErr error
	select {
	case serveErr = <-served:
	case <-shutdown.Done():
	}
	gate.stopAdmission()
	drain, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	err := srv.Shutdown(drain)
	if err != nil {
		err = errors.Join(err, srv.Close())
	}
	if serveErr == nil {
		serveErr = <-served
	}
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	// No Add can race this Wait. The grace period bounds transport shutdown,
	// not the lifetime of the store underneath an uncooperative handler.
	gate.active.Wait()
	return errors.Join(serveErr, err)
}
