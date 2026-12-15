package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestDrainRejectsLateRequest(t *testing.T) {
	gate := &requestGate{next: http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("late handler entered") })}
	gate.stopAdmission()
	w := httptest.NewRecorder()
	gate.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatal(w.Code)
	}
}

func TestShutdownTimeoutWaitsForHandler(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	started, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(canceled)
		<-release
	})
	done := make(chan error, 1)
	go func() { done <- serveUntilDrained(ctx, listener, handler, 20*time.Millisecond) }()
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		client := http.Client{Timeout: 5 * time.Second}
		if resp, err := client.Get("http://" + listener.Addr().String()); err == nil {
			resp.Body.Close()
		}
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("handler did not start")
	}
	stop()
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("forced close did not cancel request")
	}
	select {
	case err := <-done:
		t.Fatalf("returned before handler finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("drain stuck")
	}
	<-clientDone
}
