package store

import (
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

type stubResolveRuntime struct {
	execResp    rhiza.ExecuteResponse
	execErr     error
	queryErr    error
	queryCalls  int
	resolveResp rhiza.ResolveExecuteResult
	resolveErr  error
	resolveCall int
}

func (r *stubResolveRuntime) Execute(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
	return r.execResp, r.execErr
}

func (r *stubResolveRuntime) Query(_ context.Context, req rhiza.QueryRequest) (rhiza.QueryResponse, error) {
	r.queryCalls++
	if req.Consistency != "linearizable" {
		return rhiza.QueryResponse{}, errors.New("expected linearizable catch-up query")
	}
	return rhiza.QueryResponse{}, r.queryErr
}

func (r *stubResolveRuntime) Migrate(context.Context, []rhiza.Migration) error { return nil }

func (r *stubResolveRuntime) ResolveExecute(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
	r.resolveCall++
	return r.resolveResp, r.resolveErr
}

func TestExecuteRhizaDirectResolveExecute(t *testing.T) {
	origErr := &network.CommitUnknownError{RequestID: "req-1", Cause: rhiza.ErrCommitUnknown}
	req := rhiza.ExecuteRequest{RequestID: "req-1", Statements: []rhiza.SQLStatement{{SQL: "SELECT 1"}}}

	t.Run("committed with confirmed durability", func(t *testing.T) {
		rt := &stubResolveRuntime{
			execErr: origErr,
			resolveResp: rhiza.ResolveExecuteResult{
				State:      rhiza.ResolveExecuteRetained,
				Durability: rhiza.ResolveExecuteDurabilityConfirmed,
				Receipt:    &rhiza.MutationReceipt{Status: rhiza.MutationCommitted},
				Statements: []rhiza.SQLStatementResult{{RowsAffected: 1}},
			},
		}
		s := &Store{kind: "rhiza", runtime: rt}
		resp, err := s.executeRhiza(context.Background(), req)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if resp.Status != rhiza.MutationCommitted || len(resp.Statements) != 1 || rt.queryCalls != 1 || rt.resolveCall != 1 {
			t.Fatalf("unexpected resp=%+v queryCalls=%d resolveCalls=%d", resp, rt.queryCalls, rt.resolveCall)
		}
	})

	t.Run("rejected receipt returned instead of commit_unknown", func(t *testing.T) {
		rt := &stubResolveRuntime{
			execErr: origErr,
			resolveResp: rhiza.ResolveExecuteResult{
				State:      rhiza.ResolveExecuteRetained,
				Durability: rhiza.ResolveExecuteDurabilityNotConfigured,
				Receipt:    &rhiza.MutationReceipt{Status: rhiza.MutationRejected, ErrorCode: "precondition_failed"},
			},
		}
		s := &Store{kind: "rhiza", runtime: rt}
		resp, err := s.executeRhiza(context.Background(), req)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if resp.Status != rhiza.MutationRejected || resp.ErrorCode != "precondition_failed" {
			t.Fatalf("unexpected resp=%+v", resp)
		}
	})

	t.Run("unknown durability preserves CommitUnknownError", func(t *testing.T) {
		rt := &stubResolveRuntime{
			execErr: origErr,
			resolveResp: rhiza.ResolveExecuteResult{
				State:      rhiza.ResolveExecuteRetained,
				Durability: rhiza.ResolveExecuteDurabilityUnknown,
				Receipt:    &rhiza.MutationReceipt{Status: rhiza.MutationCommitted},
			},
		}
		s := &Store{kind: "rhiza", runtime: rt}
		_, err := s.executeRhiza(context.Background(), req)
		var unknown *network.CommitUnknownError
		if !errors.As(err, &unknown) || unknown.RequestID != "req-1" {
			t.Fatalf("expected original CommitUnknownError, got %v", err)
		}
	})

	t.Run("linearizable catch-up failure skips ResolveExecute", func(t *testing.T) {
		rt := &stubResolveRuntime{
			execErr:  origErr,
			queryErr: rhiza.ErrQuorumUnavailable,
		}
		s := &Store{kind: "rhiza", runtime: rt}
		_, err := s.executeRhiza(context.Background(), req)
		if !errors.Is(err, rhiza.ErrCommitUnknown) || rt.resolveCall != 0 {
			t.Fatalf("expected original ErrCommitUnknown with 0 resolve calls, got err=%v calls=%d", err, rt.resolveCall)
		}
	})
}
