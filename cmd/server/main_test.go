package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestTopologyLabel(t *testing.T) {
	for _, test := range []struct {
		members int
		want    string
	}{
		{0, "standalone/rhiza"},
		{1, "standalone/rhiza"},
		{2, "ha/rhiza"},
	} {
		if got := topologyLabel(test.members); got != test.want {
			t.Fatalf("%d = %q, want %q", test.members, got, test.want)
		}
	}
}

func TestCheckHealth(t *testing.T) {
	okServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer okServer.Close()
	if err := checkHealth(okServer.URL); err != nil {
		t.Fatalf("expected 200 healthcheck to pass, got %v", err)
	}

	failServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer failServer.Close()
	if err := checkHealth(failServer.URL); err == nil {
		t.Fatal("expected non-200 healthcheck to fail")
	}
}
