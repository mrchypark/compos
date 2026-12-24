package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

// UnknownSQLCommit identifies an unresolved original. It does not retain the
// request payload or persist anything across process loss.
type UnknownSQLCommit struct {
	RequestID string
	Cause     error
}

func (e *UnknownSQLCommit) Error() string {
	return fmt.Sprintf("SQL outcome unknown for request %s: %v", e.RequestID, e.Cause)
}
func (e *UnknownSQLCommit) Unwrap() []error { return []error{rhiza.ErrCommitUnknown, e.Cause} }

func validCommittedSQL(r rhiza.ExecuteResponse) bool {
	return r.Status == "committed" && r.Slot > 0 && r.RetryThroughSlot >= uint64(r.Slot) && r.ErrorCode == ""
}

// acquireManagedSQL serializes only this Store; it is not a cluster lock.
func (s *Store) acquireManagedSQL(ctx context.Context) error {
	s.managedSQLInit.Do(func() { s.managedSQLGate = make(chan struct{}, 1) })
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case s.managedSQLGate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-s.managedSQLGate
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) releaseManagedSQL() { <-s.managedSQLGate }

// RecoverManagedSQL asks the same Host to resolve its retained original; it
// never submits SQL. Missing or mismatched results do not prove non-execution.
func (s *Store) RecoverManagedSQL(ctx context.Context, requestID string) (rhiza.ExecuteResponse, error) {
	if err := s.acquireManagedSQL(ctx); err != nil {
		return rhiza.ExecuteResponse{}, err
	}
	defer s.releaseManagedSQL()
	return s.recoverManagedSQL(ctx, requestID)
}

func (s *Store) recoverManagedSQL(ctx context.Context, requestID string) (rhiza.ExecuteResponse, error) {
	if s.recoverSQL == nil {
		return rhiza.ExecuteResponse{}, errors.New("managed SQL recovery unavailable")
	}
	if requestID == "" || len(requestID) > 64 {
		return rhiza.ExecuteResponse{}, errors.New("invalid SQL recovery request ID")
	}
	// The current API has no independently persisted cluster/generation
	// binding. Only this process's observed pending request is eligible.
	if s.pendingSQL != requestID {
		return rhiza.ExecuteResponse{}, &UnknownSQLCommit{requestID, errors.New("request is not the pending original observed by this process")}
	}
	if s.pendingSQL == requestID && s.pendingMismatch {
		return rhiza.ExecuteResponse{}, &UnknownSQLCommit{requestID, errors.New("submission identity mismatch requires external investigation")}
	}
	r, err := s.recoverSQL(ctx, network.RequestStatusRequest{Kind: "sql", RequestID: requestID})
	if err != nil {
		return rhiza.ExecuteResponse{}, &UnknownSQLCommit{requestID, err}
	}
	if r.Kind != "sql" || !bytes.Equal(r.RequestID, []byte(requestID)) || r.SQL == nil || !validCommittedSQL(*r.SQL) {
		return rhiza.ExecuteResponse{}, &UnknownSQLCommit{requestID, errors.New("original receipt unavailable or invalid")}
	}
	if s.pendingSQL == requestID {
		s.pendingSQL = ""
	}
	return *r.SQL, nil
}

type resolveExecuteRuntime interface {
	ResolveExecute(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error)
}

func (s *Store) resolveDirectUnknown(ctx context.Context, request rhiza.ExecuteRequest, origErr error) (rhiza.ExecuteResponse, error) {
	resolver, ok := s.runtime.(resolveExecuteRuntime)
	if !ok {
		return rhiza.ExecuteResponse{}, origErr
	}
	resolveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	// Catch up local materialized state before reading local _rhiza_idempotency.
	if _, err := s.runtime.Query(resolveCtx, rhiza.QueryRequest{SQL: "SELECT 1", Consistency: "linearizable"}); err != nil {
		return rhiza.ExecuteResponse{}, origErr
	}
	resolved, err := resolver.ResolveExecute(resolveCtx, request)
	if err != nil || resolved.State != rhiza.ResolveExecuteRetained || resolved.Receipt == nil ||
		resolved.Durability == rhiza.ResolveExecuteDurabilityUnknown {
		return rhiza.ExecuteResponse{}, origErr
	}
	return rhiza.ExecuteResponse{MutationReceipt: *resolved.Receipt, Statements: resolved.Statements}, nil
}

func (s *Store) executeRhiza(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
	if s.recoverSQL == nil {
		response, err := s.runtime.Execute(ctx, request)
		if errors.Is(err, rhiza.ErrCommitUnknown) {
			return s.resolveDirectUnknown(ctx, request, err)
		}
		return response, err
	}
	if err := s.acquireManagedSQL(ctx); err != nil {
		return rhiza.ExecuteResponse{}, err
	}
	defer s.releaseManagedSQL()
	if s.pendingSQL != "" {
		return rhiza.ExecuteResponse{}, &managedsql.SQLNotSubmittedError{Stage: managedsql.SQLStagePending, RecoveryRequired: true, Cause: &UnknownSQLCommit{s.pendingSQL, errors.New("earlier SQL outcome unresolved")}}
	}
	response, err := s.runtime.Execute(ctx, request)
	var notSubmitted *managedsql.SQLNotSubmittedError
	if errors.As(err, &notSubmitted) {
		return response, err
	}
	var unknown *network.CommitUnknownError
	if errors.As(err, &unknown) {
		if unknown.RequestID != request.RequestID {
			s.pendingSQL = request.RequestID
			s.pendingMismatch = true
			return rhiza.ExecuteResponse{}, &UnknownSQLCommit{request.RequestID, errors.New("unknown result request ID mismatch")}
		}
		s.pendingSQL = request.RequestID
		return s.recoverManagedSQL(ctx, request.RequestID)
	}
	if errors.Is(err, rhiza.ErrCommitUnknown) {
		s.pendingSQL = request.RequestID
		return s.recoverManagedSQL(ctx, request.RequestID)
	}
	if err != nil {
		// Once Execute has been called, an unclassified error (including a
		// timeout or quorum error) is not evidence of non-submission. Do not
		// infer that a selector from this error identifies the retained original.
		s.pendingSQL = request.RequestID
		s.pendingMismatch = true
		return rhiza.ExecuteResponse{}, &UnknownSQLCommit{request.RequestID, err}
	}
	if (response.Status == "committed" && !validCommittedSQL(response)) || (response.Status != "committed" && response.ErrorCode == "") {
		s.pendingSQL = request.RequestID
		return rhiza.ExecuteResponse{}, &UnknownSQLCommit{request.RequestID, errors.New("invalid committed receipt")}
	}
	return response, nil
}
