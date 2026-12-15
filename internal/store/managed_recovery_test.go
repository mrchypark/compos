package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

type recoveryRuntime struct {
	response rhiza.ExecuteResponse
	err      error
	calls    int
}

func TestManagedGateWaitRespectsCancellation(t *testing.T) {
	for _, recover := range []bool{false, true} {
		t.Run(map[bool]string{false: "execute", true: "recover"}[recover], func(t *testing.T) {
			runtime := &recoveryRuntime{}
			s := &Store{runtime: runtime, recoverSQL: func(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
				t.Error("recovery reached Host")
				return managedsql.RecoveryResult{}, nil
			}}
			if err := s.acquireManagedSQL(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer s.releaseManagedSQL()
			ctx, cancel := context.WithCancel(context.Background())
			started, done := make(chan struct{}), make(chan error, 1)
			go func() {
				close(started)
				if recover {
					_, err := s.RecoverManagedSQL(ctx, "id")
					done <- err
					return
				}
				done <- s.ApplyStatements(ctx, "id", nil)
			}()
			<-started
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("error=%v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("canceled request did not return while gate held")
			}
			if runtime.calls != 0 {
				t.Fatalf("unexpected submissions: %d", runtime.calls)
			}
		})
	}
}

func (r *recoveryRuntime) Execute(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
	r.calls++
	return r.response, r.err
}
func (*recoveryRuntime) Query(context.Context, rhiza.QueryRequest) (rhiza.QueryResponse, error) {
	return rhiza.QueryResponse{}, nil
}
func (*recoveryRuntime) Migrate(context.Context, []rhiza.Migration) error { return nil }

func committedReceipt() rhiza.ExecuteResponse {
	var r rhiza.ExecuteResponse
	r.Status, r.Slot, r.RetryThroughSlot = "committed", 3, 5
	return r
}

func TestManagedUnknownRecoversExactOriginalWithoutResubmission(t *testing.T) {
	runtime := &recoveryRuntime{err: &network.CommitUnknownError{RequestID: "original"}}
	recovered := 0
	s := &Store{runtime: runtime, recoverSQL: func(_ context.Context, req network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
		recovered++
		if req.Kind != "sql" || req.RequestID != "original" {
			t.Fatalf("wrong selector: %+v", req)
		}
		receipt := committedReceipt()
		return managedsql.RecoveryResult{Kind: "sql", RequestID: []byte("original"), SQL: &receipt}, nil
	}}
	if err := s.ApplyStatements(context.Background(), "original", []rhiza.SQLStatement{{SQL: "INSERT INTO x VALUES(1)"}}); err != nil {
		t.Fatal(err)
	}
	if runtime.calls != 1 || recovered != 1 {
		t.Fatalf("execute=%d recover=%d", runtime.calls, recovered)
	}
}

func TestManagedRecoveryRejectsUnverifiedReceipts(t *testing.T) {
	valid := committedReceipt()
	invalidSlot := valid
	invalidSlot.Slot = 0
	invalidWindow := valid
	invalidWindow.RetryThroughSlot = 1
	invalidCode := valid
	invalidCode.ErrorCode = "failed"
	for _, tc := range []managedsql.RecoveryResult{
		{}, {Kind: "kv", RequestID: []byte("x"), SQL: &valid}, {Kind: "sql", RequestID: []byte("other"), SQL: &valid},
		{Kind: "sql", RequestID: []byte("x"), SQL: &invalidSlot}, {Kind: "sql", RequestID: []byte("x"), SQL: &invalidWindow}, {Kind: "sql", RequestID: []byte("x"), SQL: &invalidCode},
	} {
		s := &Store{pendingSQL: "x", recoverSQL: func(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error) { return tc, nil }}
		_, err := s.RecoverManagedSQL(context.Background(), "x")
		if !errors.Is(err, rhiza.ErrCommitUnknown) {
			t.Fatalf("result=%+v err=%v", tc, err)
		}
	}
}

func TestManagedRecoveryRefusesIDNotObservedByThisProcess(t *testing.T) {
	called := false
	s := &Store{recoverSQL: func(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
		called = true
		return managedsql.RecoveryResult{}, nil
	}}
	_, err := s.RecoverManagedSQL(context.Background(), "prior-process-id")
	if !errors.Is(err, rhiza.ErrCommitUnknown) || called {
		t.Fatalf("err=%v called=%v", err, called)
	}
}

func TestManagedNotSubmittedDoesNotResolveOrClaimPriorOutcome(t *testing.T) {
	runtime := &recoveryRuntime{err: &managedsql.SQLNotSubmittedError{RecoveryRequired: true, Cause: rhiza.ErrCommitUnknown}}
	s := &Store{runtime: runtime, recoverSQL: func(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
		t.Fatal("must not recover this request")
		return managedsql.RecoveryResult{}, nil
	}}
	err := s.ApplyStatements(context.Background(), "x", nil)
	var notSubmitted *managedsql.SQLNotSubmittedError
	if !errors.As(err, &notSubmitted) || !notSubmitted.RecoveryRequired {
		t.Fatalf("err=%v", err)
	}
}

func TestManagedInvalidSuccessfulReceiptIsUnknown(t *testing.T) {
	runtime := &recoveryRuntime{response: rhiza.ExecuteResponse{}}
	runtime.response.Status = "committed"
	s := &Store{runtime: runtime, recoverSQL: func(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
		t.Fatal("must not infer success")
		return managedsql.RecoveryResult{}, nil
	}}
	err := s.ApplyStatements(context.Background(), "x", nil)
	if !errors.Is(err, rhiza.ErrCommitUnknown) {
		t.Fatalf("err=%v", err)
	}
}

func TestManagedUnknownBlocksNewWritesUntilOriginalRecovered(t *testing.T) {
	runtime := &recoveryRuntime{err: &network.CommitUnknownError{RequestID: "original"}}
	recoveryReady := false
	s := &Store{runtime: runtime, recoverSQL: func(_ context.Context, req network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
		if !recoveryReady {
			return managedsql.RecoveryResult{}, errors.New("unavailable")
		}
		receipt := committedReceipt()
		return managedsql.RecoveryResult{Kind: "sql", RequestID: []byte(req.RequestID), SQL: &receipt}, nil
	}}
	if err := s.ApplyStatements(context.Background(), "original", nil); !errors.Is(err, rhiza.ErrCommitUnknown) {
		t.Fatalf("first error=%v", err)
	}
	err := s.ApplyStatements(context.Background(), "new", nil)
	var blocked *managedsql.SQLNotSubmittedError
	var pending *UnknownSQLCommit
	if !errors.As(err, &blocked) || !blocked.RecoveryRequired || !errors.As(err, &pending) || pending.RequestID != "original" || runtime.calls != 1 {
		t.Fatalf("err=%v calls=%d", err, runtime.calls)
	}
	recoveryReady = true
	if _, err := s.RecoverManagedSQL(context.Background(), "original"); err != nil {
		t.Fatal(err)
	}
	runtime.err = nil
	runtime.response = committedReceipt()
	if err := s.ApplyStatements(context.Background(), "new", nil); err != nil {
		t.Fatal(err)
	}
	if runtime.calls != 2 {
		t.Fatalf("execute calls=%d", runtime.calls)
	}
}

func TestManagedMismatchedUnknownIdentityCannotReleaseGate(t *testing.T) {
	runtime := &recoveryRuntime{err: &network.CommitUnknownError{RequestID: "different"}}
	s := &Store{runtime: runtime, recoverSQL: func(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
		t.Fatal("ambiguous identity cannot be resolved as the attempted request")
		return managedsql.RecoveryResult{}, nil
	}}
	if err := s.ApplyStatements(context.Background(), "attempted", nil); !errors.Is(err, rhiza.ErrCommitUnknown) {
		t.Fatal(err)
	}
	if _, err := s.RecoverManagedSQL(context.Background(), "attempted"); !errors.Is(err, rhiza.ErrCommitUnknown) {
		t.Fatal(err)
	}
	var blocked *managedsql.SQLNotSubmittedError
	if err := s.ApplyStatements(context.Background(), "next", nil); !errors.As(err, &blocked) || !blocked.RecoveryRequired {
		t.Fatalf("err=%v", err)
	}
}
