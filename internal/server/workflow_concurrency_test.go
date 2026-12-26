package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mrchypark/compos/internal/kernel"
	"github.com/mrchypark/compos/internal/store"
)

func TestWorkflowErrorClassification(t *testing.T) {
	t.Parallel()
	terminalErr := &kernel.CommandError{Outcome: "precondition_failed", Message: "work stream is already terminal"}
	if !isWorkTerminalError(terminalErr) {
		t.Fatal("expected work stream terminal error to match isWorkTerminalError")
	}
	if isWorkCASConflictError(terminalErr) || isWorkflowRetryableError(terminalErr) {
		t.Fatal("terminal error must not be classified as retryable CAS conflict")
	}

	casErr := &kernel.CommandError{Outcome: "precondition_failed", Message: "command state changed before apply"}
	if !isWorkCASConflictError(casErr) || !isWorkflowRetryableError(casErr) {
		t.Fatal("expected CAS conflict to be classified as retryable")
	}

	for _, err := range []error{
		&kernel.CommandError{Outcome: "quorum_unavailable", Message: "quorum lost", Retryable: true},
		&kernel.CommandError{Outcome: "commit_unknown", Message: "unknown"},
		context.DeadlineExceeded,
		context.Canceled,
	} {
		if !isWorkflowRetryableError(err) {
			t.Fatalf("expected %v to be retryable", err)
		}
	}

	for _, err := range []error{
		&kernel.CommandError{Outcome: "validation_failed", Message: "bad input"},
		&kernel.CommandError{Outcome: "schema_mismatch", Message: "bad schema"},
		errors.New("child function failed"),
	} {
		if isWorkflowRetryableError(err) {
			t.Fatalf("expected deterministic error %v not to be retryable", err)
		}
	}
}

func TestRunExecutorDispatcherExitsOnStoreClose(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, err := store.OpenLocalRhiza(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := New(s)
	defer srv.Close()
	if err := srv.EnableExecutor("http://127.0.0.1:1", "tok"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	srv.wakeExecutor()
	select {
	case <-srv.executorDone:
	case <-time.After(3 * time.Second):
		t.Fatal("runExecutorDispatcher did not exit after Store.Close()")
	}
}
