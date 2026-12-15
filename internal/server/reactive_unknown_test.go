package server

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/mrchypark/compos/internal/kernel"
	"github.com/mrchypark/compos/internal/store"
)

func TestReactiveUnknownIsClaimedNotRejectedOrResubmitted(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, store.Options{Path: filepath.Join(t.TempDir(), "db.sqlite")})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := "2026-01-01T00:00:00Z"
	for _, q := range []string{
		`INSERT INTO workspaces VALUES('w','w','W',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`,
		`INSERT INTO reactive_rules(id,workspace_id,automation_id,rule_key,name,status,current_revision_id,version,activation_event_cursor,circuit_breaker_status,created_at,updated_at,created_by_principal_id,updated_by_principal_id) VALUES('r','w','auto','r','R','active','rev',1,'0','closed','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z','dev','dev')`,
		`INSERT INTO reactive_rule_revisions(id,workspace_id,rule_id,automation_id,definition_schema_version,definition_hash,requested_actor_json,trigger_json,predicates_json,action_json,idempotency_json,limits_json,created_at,created_by_principal_id) VALUES('rev','w','r','auto',1,'sha256:x','{}','{}','{}','{}','{}','{"failure_threshold":3}','2026-01-01T00:00:00Z','dev')`,
	} {
		if _, err := db.DB().Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	h := &Server{store: db, kernel: kernel.NewStoreExecutor(db)}
	calls := 0
	h.reactiveExecute = func(context.Context, string, kernel.Command) (kernel.Receipt, error) {
		calls++
		return kernel.Receipt{}, &kernel.CommandError{Outcome: "commit_unknown"}
	}
	command := kernel.Command{CommandID: "cmd", IdempotencyKey: "idem", WorkspaceID: "w", CommandType: "object.create", Target: kernel.Target{AggregateType: "object_instance"}, Preconditions: []kernel.Precondition{}, Payload: json.RawMessage(`{}`), Causation: kernel.Causation{Source: "automation"}}
	candidate := reactiveRuleCandidate{workspaceID: "w", ruleID: "r", revisionID: "rev", automationID: "auto", eventID: "event"}
	if err := h.insertReactiveRuleEvaluation(ctx, candidate, "eval", "action", 0, "matched", "pending", "cmd", "sha256:x", "ns", "idem", map[string]any{"principal_id": "dev", "command": command}, now); err != nil {
		t.Fatal(err)
	}
	if err := h.dispatchReactiveRules(ctx); err == nil {
		t.Fatal("unknown must propagate")
	}
	for range 2 {
		if err := h.dispatchReactiveRules(ctx); err != nil {
			t.Fatal(err)
		}
	}
	restarted := &Server{store: db, kernel: kernel.NewStoreExecutor(db), reactiveExecute: h.reactiveExecute}
	if err := restarted.dispatchReactiveRules(ctx); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := db.DB().QueryRow(`SELECT dispatch_status FROM reactive_rule_evaluations WHERE id='eval'`).Scan(&status); err != nil || status != "dispatched" || calls != 1 {
		t.Fatalf("status=%s calls=%d err=%v", status, calls, err)
	}
}
