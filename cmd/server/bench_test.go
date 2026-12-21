package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/mrchypark/compos/internal/server"
	"github.com/mrchypark/compos/internal/store"
)

func BenchmarkServerWorkload(b *testing.B) {
	ctx := context.Background()
	db, err := store.Open(ctx, store.Options{Path: filepath.Join(b.TempDir(), "bench.sqlite")})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	srv := server.New(db)
	defer srv.Close()

	ts := httptest.NewServer(srv)
	defer ts.Close()
	client := ts.Client()

	postJSON := func(path string, body any, wantStatus int) map[string]any {
		raw, err := json.Marshal(body)
		if err != nil {
			b.Fatal(err)
		}
		resp, err := client.Post(ts.URL+path, "application/json", bytes.NewReader(raw))
		if err != nil {
			b.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			b.Fatal(err)
		}
		if resp.StatusCode != wantStatus {
			b.Fatalf("POST %s status=%d want=%d body=%s", path, resp.StatusCode, wantStatus, string(data))
		}
		var out map[string]any
		if err := json.Unmarshal(data, &out); err != nil {
			b.Fatal(err)
		}
		return out
	}

	getOK := func(path string) {
		resp, err := client.Get(ts.URL + path)
		if err != nil {
			b.Fatal(err)
		}
		defer resp.Body.Close()
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			b.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			b.Fatalf("GET %s status=%d", path, resp.StatusCode)
		}
	}

	ws := postJSON("/api/v1/workspaces", map[string]any{
		"name":            "Bench",
		"key":             "bench",
		"idempotency_key": "bench_ws",
	}, http.StatusCreated)
	wsID := ws["data"].(map[string]any)["id"].(string)

	_ = postJSON("/api/v1/kernel/commands", map[string]any{
		"command_id":      "cmd_def_1",
		"idempotency_key": "idem_def_1",
		"workspace_id":    wsID,
		"requested_actor": map[string]any{"type": "user", "id": "bench"},
		"command_type":    "object_type.define",
		"target":          map[string]any{"aggregate_type": "object_type", "aggregate_id": nil},
		"preconditions":   []any{},
		"payload": map[string]any{
			"key":          "orders",
			"singular":     "Order",
			"plural":       "Orders",
			"field_schema": map[string]any{"type": "object"},
		},
		"causation": map[string]any{"source": "api", "attempt_id": nil, "event_id": nil},
	}, http.StatusOK)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		getOK("/api/v1/health")
		created := postJSON("/api/v1/kernel/commands", map[string]any{
			"command_id":      fmt.Sprintf("cmd_obj_%d", i),
			"idempotency_key": fmt.Sprintf("idem_obj_%d", i),
			"workspace_id":    wsID,
			"requested_actor": map[string]any{"type": "user", "id": "bench"},
			"command_type":    "object.create",
			"target":          map[string]any{"aggregate_type": "object_instance", "aggregate_id": nil},
			"preconditions":   []any{},
			"payload": map[string]any{
				"object_type_key": "orders",
				"title":           fmt.Sprintf("Order %d", i),
				"values":          map[string]any{"name": fmt.Sprintf("order-%d", i)},
			},
			"causation": map[string]any{"source": "api", "attempt_id": nil, "event_id": nil},
		}, http.StatusOK)
		objID := created["aggregate"].(map[string]any)["id"].(string)
		getOK("/api/v1/workspaces/" + wsID + "/objects/" + objID)
		getOK("/api/v1/workspaces/" + wsID + "/objects")
	}
}
