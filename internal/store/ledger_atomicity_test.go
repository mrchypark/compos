package store

import (
	"context"
	"errors"
	"testing"

	"github.com/mrchypark/rhiza"
)

func TestRhizaLedgerUniquenessRollsBackPriorEffects(t *testing.T) {
	ctx := context.Background()
	s, err := OpenRhiza(ctx, rhiza.Config{ClusterID: "ledger-atomicity", NodeID: "n1", DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	one := int64(1)
	fixture := []rhiza.SQLStatement{
		{SQL: `INSERT INTO workspaces VALUES('w','w','W',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`, ExpectedRowsAffected: &one},
		{SQL: `INSERT INTO workspace_creation_requests VALUES('p','key','sha256:x','{}','{}','w','2026-01-01T00:00:00Z')`, ExpectedRowsAffected: &one},
		{SQL: `INSERT INTO command_ledger VALUES('c','w','p','null','{"type":"user","id":"p"}','sha256:x','key','object_type.define','{}','[]','{}','sha256:x','{}','applied','{}','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`, ExpectedRowsAffected: &one},
	}
	if err := s.ApplyStatements(ctx, "atomic-fixture", fixture); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name       string
		statements []rhiza.SQLStatement
	}{
		{"command", []rhiza.SQLStatement{
			{SQL: `INSERT INTO workspaces VALUES('command-effect','ce','CE',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`, ExpectedRowsAffected: &one},
			{SQL: `INSERT INTO command_ledger SELECT 'other',workspace_id,principal_id,requested_actor_json,effective_actor_json,actor_context_hash,idempotency_key,command_type,target_json,preconditions_json,causation_json,payload_hash,payload_json,outcome,result_json,effective_at,created_at FROM command_ledger WHERE command_id='c'`, ExpectedRowsAffected: &one},
		}},
		{"workspace", []rhiza.SQLStatement{
			{SQL: `INSERT INTO workspaces VALUES('workspace-effect','we','WE',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`, ExpectedRowsAffected: &one},
			{SQL: `INSERT INTO workspace_creation_requests VALUES('p','key','sha256:y','{}','{}','workspace-effect','2026-01-01T00:00:00Z')`, ExpectedRowsAffected: &one},
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := s.ApplyStatements(ctx, "duplicate-"+tc.name, tc.statements); !errors.Is(err, ErrMutationExecutionFailed) {
				t.Fatalf("expected uniqueness rejection, got %v", err)
			}
			var n int
			if err := s.ReadRow(ctx, ReadLinearizable, `SELECT COUNT(*) FROM workspaces WHERE id=?`, tc.name+"-effect").Scan(&n); err != nil || n != 0 {
				t.Fatalf("partial effect=%d err=%v", n, err)
			}
		})
	}
}
