package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/mrchypark/compos/internal/store"
	"github.com/mrchypark/rhiza"
)

func TestRhizaWorkspaceConflictingIntentRace(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, err := store.OpenRhiza(ctx, rhiza.Config{ClusterID: "workspace-intent-race", NodeID: "n1", DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h := newTestServer(s)
	defer h.Close()
	start := make(chan struct{})
	statuses := make(chan int, 2)
	var wg sync.WaitGroup
	for _, name := range []string{"A", "B"} {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			body, _ := json.Marshal(map[string]any{"name": name, "key": "race-" + name, "idempotency_key": "same-business-key"})
			<-start
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("POST", "/api/v1/workspaces", bytes.NewReader(body)))
			statuses <- w.Code
		}(name)
	}
	close(start)
	wg.Wait()
	close(statuses)
	created, conflict := 0, 0
	for code := range statuses {
		if code == 201 {
			created++
		} else if code == 409 {
			conflict++
		} else {
			t.Fatalf("unexpected status %d", code)
		}
	}
	var workspaces, ledger int
	err = s.ReadRow(ctx, store.ReadLinearizable, `SELECT (SELECT COUNT(*) FROM workspaces WHERE key IN ('race-a','race-b')), (SELECT COUNT(*) FROM workspace_creation_requests WHERE idempotency_key='same-business-key')`).Scan(&workspaces, &ledger)
	if err != nil || created != 1 || conflict != 1 || workspaces != 1 || ledger != 1 {
		t.Fatalf("created=%d conflict=%d workspaces=%d ledger=%d err=%v", created, conflict, workspaces, ledger, err)
	}
}
