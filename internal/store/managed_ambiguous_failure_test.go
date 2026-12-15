package store

import (
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestManagedExecuteUnclassifiedFailureRemainsUnknown(t *testing.T) {
	for _, cause := range []error{context.DeadlineExceeded, rhiza.ErrQuorumUnavailable, errors.New("transport failed")} {
		runtime := &recoveryRuntime{err: cause}
		s := &Store{runtime: runtime, recoverSQL: func(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
			t.Fatal("unverified selector must not be recovered")
			return managedsql.RecoveryResult{}, nil
		}}
		err := s.ApplyStatements(context.Background(), "original", nil)
		var unknown *UnknownSQLCommit
		if !errors.As(err, &unknown) || unknown.RequestID != "original" || !errors.Is(err, cause) {
			t.Fatalf("cause=%v err=%v", cause, err)
		}
		var notSubmitted *managedsql.SQLNotSubmittedError
		if err := s.ApplyStatements(context.Background(), "replacement", nil); !errors.As(err, &notSubmitted) || !notSubmitted.RecoveryRequired || runtime.calls != 1 {
			t.Fatalf("next err=%v submissions=%d", err, runtime.calls)
		}
		if _, err := s.RecoverManagedSQL(context.Background(), "original"); !errors.Is(err, rhiza.ErrCommitUnknown) {
			t.Fatalf("ambiguous recovery err=%v", err)
		}
	}
}
