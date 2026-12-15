package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/compos/internal/kernel"
	"github.com/mrchypark/compos/internal/store"
)

func TestConductorUnknownStaysPendingAndNeverResubmits(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, store.Options{Path: filepath.Join(t.TempDir(), "db.sqlite")})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := "2026-01-01T00:00:00Z"
	if _, err := db.DB().Exec(`INSERT INTO workspaces VALUES('w','w','W',1,?,?)`, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().Exec(`INSERT INTO adapter_inbound_events VALUES('a','w','conductor','cb','sha256:v2:x','{}','appended',?)`, now); err != nil {
		t.Fatal(err)
	}
	h := newTestServer(db)
	defer h.Close()
	calls := 0
	h.conductorExecute = func(context.Context, string, kernel.Command) (kernel.Receipt, error) {
		calls++
		return kernel.Receipt{}, &kernel.CommandError{Outcome: "commit_unknown", Retryable: false, Message: "uncertain"}
	}
	callback := conductorCallback{CallbackID: "cb", WorkspaceID: "w", ExecutionRequestID: "inv", RuntimeStatus: "failed", Result: json.RawMessage(`{}`)}
	w := httptest.NewRecorder()
	if h.reduceConductorCallback(w, httptest.NewRequest("POST", "/", nil), callback, "stream", "dev", "function.requested") {
		t.Fatal("unknown returned success")
	}
	if w.Code != 503 || !strings.Contains(w.Body.String(), `"commit_unknown"`) || !strings.Contains(w.Body.String(), `"retryable":false`) {
		t.Fatalf("response=%d %s", w.Code, w.Body.String())
	}
	for range 2 {
		if _, err := h.resolveConductorCallback(ctx, callback, "stream", "dev", "function.requested"); err == nil {
			t.Fatal("missing ledger reported resolved")
		}
	}
	var state string
	if err := db.DB().QueryRow(`SELECT status FROM adapter_inbound_events WHERE id='a'`).Scan(&state); err != nil || state != "appended" || calls != 1 {
		t.Fatalf("state=%s calls=%d err=%v", state, calls, err)
	}
}

func TestUncertainCommandOutcomesAreNotDefinitiveRejections(t *testing.T) {
	for _, outcome := range []string{"commit_unknown", "sql_not_submitted", "quorum_unavailable", "unknown"} {
		for _, recovery := range []bool{false, true} {
			if definitiveCommandRejection(&kernel.CommandError{Outcome: outcome, Retryable: false, RecoveryRequired: recovery}) {
				t.Fatalf("%s classified rejected (recovery=%v)", outcome, recovery)
			}
		}
	}
	if !definitiveCommandRejection(&kernel.CommandError{Outcome: "validation_failed"}) {
		t.Fatal("definitive validation rejection was not recognized")
	}
}

func TestConductorPendingFairScan(t *testing.T) {
	ctx := t.Context()
	db, err := store.Open(ctx, store.Options{Path: filepath.Join(t.TempDir(), "db.sqlite")})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := "2026-01-01T00:00:00Z"
	for _, w := range []string{"a", "b"} {
		if _, err := db.DB().Exec("INSERT INTO workspaces VALUES(?,?,?,1,?,?)", w, w, w, now, now); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 101; i++ {
		id := fmt.Sprintf("cb%03d", i)
		w := "a"
		if i == 100 {
			w = "b"
		}
		payload := canonical(conductorCallback{CallbackID: id, WorkspaceID: w, ExecutionRequestID: id})
		if _, err := db.DB().Exec("INSERT INTO adapter_inbound_events VALUES(?,?,'conductor',?,'sha256:v2:x',?,'appended',?)", id, w, id, payload, now); err != nil {
			t.Fatal(err)
		}
	}
	h := newTestServer(db)
	defer h.Close()
	h.conductorExecute = func(context.Context, string, kernel.Command) (kernel.Receipt, error) {
		t.Fatal("resubmitted pending callback")
		return kernel.Receipt{}, nil
	}
	var cursor conductorCursor
	for i, want := range []int{100, 1, 100} {
		err := h.reducePendingConductorCallbacks(ctx, &cursor)
		if err == nil || !strings.HasPrefix(err.Error(), fmt.Sprintf("%d unresolved callbacks:", want)) || !strings.Contains(err.Error(), "commit_unknown") {
			t.Fatalf("pass %d: %v", i, err)
		}
	}
	var remaining int
	if err := db.DB().QueryRow("SELECT count(*) FROM adapter_inbound_events WHERE status='appended'").Scan(&remaining); err != nil || remaining != 101 {
		t.Fatalf("pending=%d err=%v", remaining, err)
	}
}
