package server

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/mrchypark/compos/internal/kernel"
	"github.com/mrchypark/compos/internal/store"
	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestUnknownCommitExposesOriginalSelectorWithoutRetry(t *testing.T) {
	for _, handle := range []func(http.ResponseWriter){
		func(w http.ResponseWriter) {
			dbError(w, &store.UnknownSQLCommit{RequestID: "original", Cause: errors.New("uncertain")})
		},
		func(w http.ResponseWriter) {
			commandError(w, &kernel.CommandError{Outcome: "commit_unknown", RequestID: "original"})
		},
	} {
		w := httptest.NewRecorder()
		handle(w)
		if w.Code != http.StatusServiceUnavailable || !bytes.Contains(w.Body.Bytes(), []byte(`"request_id":"original"`)) || !bytes.Contains(w.Body.Bytes(), []byte(`"retryable":false`)) {
			t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
		}
	}
}

func TestWorkspaceUnknownCommitIsNeverAdvertisedRetryable(t *testing.T) {
	for _, err := range []error{rhiza.ErrCommitUnknown, &network.CommitUnknownError{RequestID: "original"}, &store.UnknownSQLCommit{RequestID: "original", Cause: errors.New("uncertain")}} {
		w := httptest.NewRecorder()
		workspaceError(w, err)
		if w.Code != http.StatusServiceUnavailable || !bytes.Contains(w.Body.Bytes(), []byte(`"code":"commit_unknown"`)) || !bytes.Contains(w.Body.Bytes(), []byte(`"retryable":false`)) {
			t.Fatalf("error=%v status=%d body=%s", err, w.Code, w.Body.String())
		}
		if err != rhiza.ErrCommitUnknown && !bytes.Contains(w.Body.Bytes(), []byte(`"request_id":"original"`)) {
			t.Fatalf("missing request ID: %s", w.Body.String())
		}
	}
}

func TestWorkspaceNotSubmittedRetainsEarlierRecoveryWarning(t *testing.T) {
	w := httptest.NewRecorder()
	workspaceError(w, &managedsql.SQLNotSubmittedError{RecoveryRequired: true, Cause: &store.UnknownSQLCommit{RequestID: "earlier", Cause: errors.New("unknown")}})
	if w.Code != http.StatusServiceUnavailable || !bytes.Contains(w.Body.Bytes(), []byte(`"code":"sql_not_submitted"`)) || !bytes.Contains(w.Body.Bytes(), []byte(`"recovery_required":true`)) || !bytes.Contains(w.Body.Bytes(), []byte(`"request_id":"earlier"`)) {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestRecoveryEndpointDoesNotTreatUnavailableAsNoEffect(t *testing.T) {
	db, err := store.Open(context.Background(), store.Options{Path: filepath.Join(t.TempDir(), "db.sqlite")})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	handler := newTestServer(db)
	defer handler.Close()
	w := request(t, handler, "POST", "/internal/v1/rhiza/recover-sql", map[string]any{"request_id": "x"})
	if w.Code != http.StatusServiceUnavailable || !bytes.Contains(w.Body.Bytes(), []byte(`"code":"commit_unknown"`)) || !bytes.Contains(w.Body.Bytes(), []byte(`"retryable":false`)) {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
}
