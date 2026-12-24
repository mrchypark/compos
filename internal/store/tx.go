package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/mrchypark/rhiza"
)

var (
	ErrMutationPreconditionFailed = errors.New("mutation precondition failed")
	ErrMutationExecutionFailed    = errors.New("mutation execution failed")
)

func (s *Store) ApplyStatements(ctx context.Context, requestID string, statements []rhiza.SQLStatement) error {
	response, err := s.executeRhiza(ctx, rhiza.ExecuteRequest{
		RequestID: compactSQLRequestID(requestID), Statements: statements,
	})
	if err != nil {
		return err
	}
	if response.Status == "committed" {
		return nil
	}
	if response.ErrorCode == rhiza.MutationErrorCodePreconditionFailed {
		return fmt.Errorf("%w: %s", ErrMutationPreconditionFailed, response.ErrorCode)
	}
	if response.ErrorCode == rhiza.MutationErrorCodeExecutionFailed {
		return fmt.Errorf("%w: %s", ErrMutationExecutionFailed, response.ErrorCode)
	}
	return fmt.Errorf("commit Rhiza statement batch rejected: status=%s code=%s", response.Status, response.ErrorCode)
}

func (s *Store) Exec(ctx context.Context, requestID, query string, args ...any) error {
	_, err := s.ExecAffected(ctx, requestID, query, args...)
	return err
}

// ExecAffected executes one write through the canonical store boundary.
func (s *Store) ExecAffected(ctx context.Context, requestID, query string, args ...any) (int64, error) {
	response, err := s.executeRhiza(ctx, rhiza.ExecuteRequest{
		RequestID: compactSQLRequestID(requestID), SQL: query, Args: args,
	})
	if err != nil {
		return 0, err
	}
	if response.Status != "committed" {
		return 0, fmt.Errorf("commit rhiza statement rejected: status=%s code=%s", response.Status, response.ErrorCode)
	}
	return response.RowsAffected, nil
}
