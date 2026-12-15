package server

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/mrchypark/compos/internal/kernel"
	"github.com/mrchypark/compos/internal/store"
)

func reactiveFairnessFixture(t *testing.T) (*Server, *store.Store) {
	t.Helper()
	db, err := store.Open(context.Background(), store.Options{Path: filepath.Join(t.TempDir(), "db.sqlite")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range []string{
		`INSERT INTO workspaces VALUES('w','w','W',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`,
		`INSERT INTO reactive_rules(id,workspace_id,automation_id,rule_key,name,status,current_revision_id,version,activation_event_cursor,circuit_breaker_status,created_at,updated_at,created_by_principal_id,updated_by_principal_id) VALUES('r','w','auto','r','R','active','rev',1,'0','closed','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z','dev','dev')`,
		`INSERT INTO reactive_rule_revisions(id,workspace_id,rule_id,automation_id,definition_schema_version,definition_hash,requested_actor_json,trigger_json,predicates_json,action_json,idempotency_json,limits_json,created_at,created_by_principal_id) VALUES('rev','w','r','auto',1,'sha256:x','{}','{}','{}','{}','{}','{"failure_threshold":3}','2026-01-01T00:00:00Z','dev')`,
	} {
		if _, err := db.DB().Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	return &Server{store: db, kernel: kernel.NewStoreExecutor(db)}, db
}

func addFairnessEvaluation(t *testing.T, s *Server, id, status string) {
	t.Helper()
	command := kernel.Command{CommandID: id, IdempotencyKey: id, WorkspaceID: "w", CommandType: "object.create", Target: kernel.Target{AggregateType: "object_instance"}, Preconditions: []kernel.Precondition{}, Payload: json.RawMessage(`{}`), Causation: kernel.Causation{Source: "automation"}}
	candidate := reactiveRuleCandidate{workspaceID: "w", ruleID: "r", revisionID: "rev", automationID: "auto", eventID: id}
	err := s.insertReactiveRuleEvaluation(context.Background(), candidate, id, "action", 0, "matched", status, id, "sha256:x", "ns", id, map[string]any{"principal_id": "dev", "command": command}, "2026-01-01T00:00:00Z")
	if err != nil {
		t.Fatal(err)
	}
}

func TestReactiveUnresolvedDispatchedDoesNotStarveFreshPending(t *testing.T) {
	s, _ := reactiveFairnessFixture(t)
	for i := 0; i < 101; i++ {
		addFairnessEvaluation(t, s, fmt.Sprintf("d%03d", i), "dispatched")
	}
	addFairnessEvaluation(t, s, "p-new", "pending")
	calls := 0
	s.reactiveExecute = func(context.Context, string, kernel.Command) (kernel.Receipt, error) {
		calls++
		return kernel.Receipt{}, &kernel.CommandError{Outcome: "commit_unknown"}
	}
	if err := s.dispatchReactiveRules(context.Background()); err == nil {
		t.Fatal("expected unknown")
	}
	if calls != 1 || s.reactiveCursors[1].id != "d099" {
		t.Fatalf("calls=%d dispatched cursor=%+v", calls, s.reactiveCursors[1])
	}
	if err := s.dispatchReactiveRules(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || s.reactiveCursors[1].id != "" {
		t.Fatalf("calls=%d cursor did not finish page=%+v", calls, s.reactiveCursors[1])
	}
}

func TestReactiveUnresolvedPendingPagesAndDispatchedCountsAgainstLimit(t *testing.T) {
	s, _ := reactiveFairnessFixture(t)
	addFairnessEvaluation(t, s, "d-one", "dispatched")
	candidate := reactiveRuleCandidate{workspaceID: "w", revisionID: "rev", limits: map[string]any{"max_pending_dispatches": 1, "max_emits_per_minute": 10000, "max_emits_per_hour": 10000}}
	limited, err := s.reactiveRuleLimited(context.Background(), candidate)
	if err != nil || !limited {
		t.Fatalf("limited=%v err=%v", limited, err)
	}
	for i := 0; i < 101; i++ {
		id := fmt.Sprintf("p%03d", i)
		addFairnessEvaluation(t, s, id, "pending")
		s.reactiveFresh.Delete(id)
	}
	addFairnessEvaluation(t, s, "z-new", "pending")
	calls := 0
	s.reactiveExecute = func(context.Context, string, kernel.Command) (kernel.Receipt, error) {
		calls++
		return kernel.Receipt{}, &kernel.CommandError{Outcome: "commit_unknown"}
	}
	if err := s.dispatchReactiveRules(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatalf("old pending resubmitted: %d", calls)
	}
	if err := s.dispatchReactiveRules(context.Background()); err == nil {
		t.Fatal("expected fresh command unknown")
	}
	if calls != 1 {
		t.Fatalf("fresh pending was starved: calls=%d", calls)
	}
}
