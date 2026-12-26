package server

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/compos/internal/kernel"
	"github.com/mrchypark/compos/internal/store"
	"github.com/mrchypark/rhiza"
)

func TestReactiveRuleCannotForceObjectMove(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, backend := range []string{"sqlite", "rhiza"} {
		t.Run(backend, func(t *testing.T) {
			var db *store.Store
			var err error
			if backend == "sqlite" {
				db, err = store.OpenLocalRhiza(ctx, t.TempDir())
			} else {
				db, err = store.OpenRhiza(ctx, rhiza.Config{ClusterID: "reactive-force", NodeID: "n1", DataDir: t.TempDir()})
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			now := "2026-01-01T00:00:00Z"
			if err := db.Exec(ctx, "test-workspace", `INSERT INTO workspaces VALUES('wks_1','one','One',1,?,?)`, now, now); err != nil {
				t.Fatal(err)
			}
			handler := &Server{store: db, kernel: kernel.NewStoreExecutor(db)}
			execute := func(id, commandType, aggregateType string, payload any) kernel.Receipt {
				t.Helper()
				raw, err := json.Marshal(payload)
				if err != nil {
					t.Fatal(err)
				}
				receipt, err := handler.kernel.Execute(ctx, "dev", kernel.Command{CommandID: id, IdempotencyKey: id, WorkspaceID: "wks_1", RequestedActor: &kernel.Actor{Type: "user", ID: "dev"}, CommandType: commandType, Target: kernel.Target{AggregateType: aggregateType}, Preconditions: []kernel.Precondition{}, Payload: raw, Causation: kernel.Causation{Source: "api"}})
				if err != nil {
					t.Fatal(err)
				}
				return receipt
			}
			execute("type", "object_type.define", "object_type", map[string]any{"key": "requests", "singular": "Request", "plural": "Requests", "field_schema": map[string]any{"type": "object", "additionalProperties": true, "state_machine": map[string]any{"initial": "requested", "transitions": map[string]any{"requested": []any{"approved"}, "approved": []any{}, "blocked": []any{}}}}})
			object := execute("object", "object.create", "object_instance", map[string]any{"object_type_key": "requests", "title": "Request", "values": map[string]any{}})
			if err := db.Exec(ctx, "test-rule", `INSERT INTO reactive_rules(id,workspace_id,automation_id,rule_key,name,status,current_revision_id,version,activation_event_cursor,circuit_breaker_status,created_at,updated_at,created_by_principal_id,updated_by_principal_id) VALUES('rule','wks_1','auto','rule','Rule','active','revision',1,'0','closed',?,?,'dev','dev')`, now, now); err != nil {
				t.Fatal(err)
			}
			if err := db.Exec(ctx, "test-revision", `INSERT INTO reactive_rule_revisions(id,workspace_id,rule_id,automation_id,definition_schema_version,definition_hash,requested_actor_json,trigger_json,predicates_json,action_json,idempotency_json,limits_json,created_at,created_by_principal_id) VALUES('revision','wks_1','rule','auto',1,'sha256:test','{}','{}','{}','{}','{}','{}',?,'dev')`, now); err != nil {
				t.Fatal(err)
			}
			for _, tc := range []struct {
				name, state, status, code string
				force                     any
			}{
				{"literal", "blocked", "rejected", "forbidden", true},
				{"rendered", "blocked", "rejected", "forbidden", map[string]any{"$from": map[string]any{"source": "event.payload", "path": "/force"}}},
				{"normal-invalid", "blocked", "rejected", "validation_failed", false},
				{"normal-valid", "approved", "applied", "", false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					candidate := reactiveRuleCandidate{workspaceID: "wks_1", ruleID: "rule", revisionID: "revision", automationID: "auto", principalID: "dev", eventID: tc.name, eventType: "object.created", aggregateType: "object_instance", aggregateID: object.Aggregate.ID, aggregateVersion: 1, payload: map[string]any{"force": true}, causation: map[string]any{"source": "api"}, trigger: map[string]any{"source": "kernel_canonical_event", "event_type": "object.created"}, predicate: map[string]any{"===": []any{1, 1}}, limits: map[string]any{"max_recursion_depth": 1, "max_emits_per_minute": 100, "max_emits_per_hour": 100, "max_pending_dispatches": 100}, action: map[string]any{"action_id": "move", "command_type": "object.move", "target_template": map[string]any{"aggregate_type": "object_instance", "aggregate_id": object.Aggregate.ID}, "preconditions_template": []any{map[string]any{"aggregate_type": "object_instance", "aggregate_id": object.Aggregate.ID, "expected_version": 1}}, "payload_template": map[string]any{"to_state": tc.state, "force": tc.force}}}
					if err := handler.evaluateReactiveRule(ctx, candidate); err != nil {
						t.Fatal(err)
					}
					if err := handler.dispatchReactiveRules(ctx); err != nil {
						t.Fatal(err)
					}
					var status, gotCode string
					if err := db.ReadRow(ctx, store.ReadLinearizable, `SELECT dispatch_status,COALESCE(last_dispatch_error_code,'') FROM reactive_rule_evaluations WHERE triggering_event_id=?`, tc.name).Scan(&status, &gotCode); err != nil {
						t.Fatal(err)
					}
					if status != tc.status || gotCode != tc.code {
						t.Fatalf("status=%s code=%s", status, gotCode)
					}
					var state string
					var version int64
					if err := db.ReadRow(ctx, store.ReadLinearizable, `SELECT state_key,version FROM object_instances WHERE id=?`, object.Aggregate.ID).Scan(&state, &version); err != nil {
						t.Fatal(err)
					}
					wantState, wantVersion := "requested", int64(1)
					if tc.status == "applied" {
						wantState, wantVersion = "approved", 2
					}
					if state != wantState || version != wantVersion {
						t.Fatalf("state=%s version=%d", state, version)
					}
				})
			}
			t.Run("recover-applied-force", func(t *testing.T) {
				object := execute("recovery-object", "object.create", "object_instance", map[string]any{"object_type_key": "requests", "title": "Recovery", "values": map[string]any{}})
				candidate := reactiveRuleCandidate{workspaceID: "wks_1", ruleID: "rule", revisionID: "revision", automationID: "auto", principalID: "dev", eventID: "recovery", eventType: "object.created", aggregateType: "object_instance", aggregateID: object.Aggregate.ID, aggregateVersion: 1, payload: map[string]any{}, causation: map[string]any{"source": "api"}, trigger: map[string]any{"source": "kernel_canonical_event", "event_type": "object.created"}, predicate: map[string]any{"===": []any{1, 1}}, limits: map[string]any{"max_recursion_depth": 1, "max_emits_per_minute": 100, "max_emits_per_hour": 100, "max_pending_dispatches": 100}, action: map[string]any{"action_id": "move", "command_type": "object.move", "target_template": map[string]any{"aggregate_type": "object_instance", "aggregate_id": object.Aggregate.ID}, "preconditions_template": []any{map[string]any{"aggregate_type": "object_instance", "aggregate_id": object.Aggregate.ID, "expected_version": 1}}, "payload_template": map[string]any{"to_state": "blocked", "force": true}}}
				if err := handler.evaluateReactiveRule(ctx, candidate); err != nil {
					t.Fatal(err)
				}
				var raw string
				if err := db.ReadRow(ctx, store.ReadLinearizable, `SELECT evaluation_json FROM reactive_rule_evaluations WHERE triggering_event_id='recovery'`).Scan(&raw); err != nil {
					t.Fatal(err)
				}
				var evaluation struct {
					PrincipalID string         `json:"principal_id"`
					Command     kernel.Command `json:"command"`
				}
				if err := json.Unmarshal([]byte(raw), &evaluation); err != nil {
					t.Fatal(err)
				}
				if _, err := handler.kernel.Execute(ctx, evaluation.PrincipalID, evaluation.Command); err != nil {
					t.Fatal(err)
				}
				if err := handler.dispatchReactiveRules(ctx); err != nil {
					t.Fatal(err)
				}
				var status, code, state string
				var version int64
				if err := db.ReadRow(ctx, store.ReadLinearizable, `SELECT dispatch_status,COALESCE(last_dispatch_error_code,'') FROM reactive_rule_evaluations WHERE triggering_event_id='recovery'`).Scan(&status, &code); err != nil {
					t.Fatal(err)
				}
				if err := db.ReadRow(ctx, store.ReadLinearizable, `SELECT state_key,version FROM object_instances WHERE id=?`, object.Aggregate.ID).Scan(&state, &version); err != nil {
					t.Fatal(err)
				}
				if status != "applied" || code != "" || state != "blocked" || version != 2 {
					t.Fatalf("status=%s code=%s state=%s version=%d", status, code, state, version)
				}
				evaluation.Command.Payload = json.RawMessage(`{"to_state":"approved","force":true}`)
				altered, err := json.Marshal(evaluation)
				if err != nil {
					t.Fatal(err)
				}
				if err := db.Exec(ctx, "conflicting-replay", `UPDATE reactive_rule_evaluations SET evaluation_json=?,dispatch_status='pending' WHERE triggering_event_id='recovery'`, string(altered)); err != nil {
					t.Fatal(err)
				}
				if err := handler.dispatchReactiveRules(ctx); err != nil {
					t.Fatal(err)
				}
				if err := db.ReadRow(ctx, store.ReadLinearizable, `SELECT dispatch_status,COALESCE(last_dispatch_error_code,'') FROM reactive_rule_evaluations WHERE triggering_event_id='recovery'`).Scan(&status, &code); err != nil {
					t.Fatal(err)
				}
				if err := db.ReadRow(ctx, store.ReadLinearizable, `SELECT state_key,version FROM object_instances WHERE id=?`, object.Aggregate.ID).Scan(&state, &version); err != nil {
					t.Fatal(err)
				}
				if status != "rejected" || code != "idempotency_conflict" || state != "blocked" || version != 2 {
					t.Fatalf("conflict status=%s code=%s state=%s version=%d", status, code, state, version)
				}
			})
		})
	}
}

func TestReactiveRuleEmitsOneKernelCommandAndRecoversByEvaluation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, handler, execute := newWorkflowTestRuntime(t)
	// Drive recovery synchronously so authority transitions cannot race a scheduler.
	if err := handler.Close(); err != nil {
		t.Fatal(err)
	}
	execute("cmd_automation_type", "object_type.define", "object_type", nil, map[string]any{"key": "notes", "singular": "Note", "plural": "Notes", "field_schema": map[string]any{"type": "object", "additionalProperties": false}})

	rule := execute("cmd_reactive_rule", "reactive_rule.define", "reactive_rule", nil, map[string]any{
		"automation_id": "auto-followup", "rule_key": "note-followup", "name": "Create one follow-up", "requested_actor": map[string]any{"type": "automation", "id": "auto-followup"},
		"trigger":     map[string]any{"source": "kernel_canonical_event", "event_type": "object.created", "event_schema_version": 1, "aggregate_type": "object_instance", "allowed_causation_sources": []any{"api", "automation"}, "excluded_automation_ids": []any{"self"}},
		"predicates":  map[string]any{"===": []any{map[string]any{"var": "payload.title"}, "Seed"}},
		"action":      map[string]any{"action_id": "create-followup", "kind": "emit_command", "command_type": "object.create", "target_template": map[string]any{"aggregate_type": "object_instance"}, "payload_template": map[string]any{"object_type_key": "notes", "title": "Follow-up", "values": map[string]any{}}, "preconditions_template": []any{}},
		"idempotency": map[string]any{}, "limits": map[string]any{"max_recursion_depth": 1, "max_emits_per_minute": 10, "max_emits_per_hour": 100, "max_pending_dispatches": 10, "failure_threshold": 3},
	})
	var revisionID string
	if err := testDBQueryRow(s, `SELECT id FROM reactive_rule_revisions WHERE rule_id=?`, rule.Aggregate.ID).Scan(&revisionID); err != nil {
		t.Fatal(err)
	}
	var cursor int64
	if err := testDBQueryRow(s, `SELECT MAX(projection_sequence) FROM projection_events WHERE workspace_id='wks_1'`).Scan(&cursor); err != nil {
		t.Fatal(err)
	}
	ruleID := rule.Aggregate.ID
	publishPayload, err := json.Marshal(map[string]any{"revision_id": revisionID, "activation_event_cursor": strconv.FormatInt(cursor, 10)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handler.kernel.Execute(ctx, "dev", kernel.Command{
		CommandID: "cmd_automation_publish", IdempotencyKey: "idem_cmd_automation_publish", WorkspaceID: "wks_1",
		RequestedActor: &kernel.Actor{Type: "user", ID: "dev"}, CommandType: "reactive_rule.publish_revision",
		Target:        kernel.Target{AggregateType: "reactive_rule", AggregateID: &ruleID},
		Preconditions: []kernel.Precondition{{AggregateType: "reactive_rule", AggregateID: ruleID, ExpectedVersion: 1}},
		Payload:       publishPayload, Causation: kernel.Causation{Source: "api"},
	}); err != nil {
		t.Fatal(err)
	}
	execute("cmd_automation_seed", "object.create", "object_instance", nil, map[string]any{"object_type_key": "notes", "title": "Seed", "values": map[string]any{}})
	if err := handler.advanceReactiveRules(ctx); err != nil {
		t.Fatal(err)
	}
	handler.wakeWorkflow()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var objects, applied int
		_ = testDBQueryRow(s, `SELECT COUNT(*) FROM object_instances i JOIN object_types t ON t.id=i.object_type_id WHERE i.workspace_id='wks_1' AND t.key='notes'`).Scan(&objects)
		_ = testDBQueryRow(s, `SELECT COUNT(*) FROM reactive_rule_evaluations WHERE rule_revision_id=? AND predicate_result='matched' AND dispatch_status='applied'`, revisionID).Scan(&applied)
		if objects == 2 && applied == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("objects=%d applied=%d", objects, applied)
		}
		time.Sleep(10 * time.Millisecond)
	}
	var dispatch, commandID string
	if err := testDBQueryRow(s, `SELECT dispatch_status,emitted_command_id FROM reactive_rule_evaluations WHERE rule_revision_id=? AND predicate_result='matched'`, revisionID).Scan(&dispatch, &commandID); err != nil || dispatch != "applied" || commandID == "" {
		t.Fatalf("dispatch=%s command=%s err=%v", dispatch, commandID, err)
	}
	var requestedActor, effectiveActor, causation string
	if err := testDBQueryRow(s, `SELECT requested_actor_json,effective_actor_json,causation_json FROM command_ledger WHERE command_id=?`, commandID).Scan(&requestedActor, &effectiveActor, &causation); err != nil || requestedActor != `{"type":"automation","id":"auto-followup"}` || effectiveActor != requestedActor || !strings.Contains(causation, `"source":"automation"`) {
		t.Fatalf("requested=%s effective=%s causation=%s err=%v", requestedActor, effectiveActor, causation, err)
	}
	var followups int
	if err := testDBQueryRow(s, `SELECT COUNT(*) FROM object_instances WHERE workspace_id='wks_1' AND title='Follow-up'`).Scan(&followups); err != nil || followups != 1 {
		t.Fatalf("followups=%d err=%v", followups, err)
	}
	if _, err := testDBExec(s, `UPDATE reactive_rule_evaluations SET dispatch_status='pending',dispatch_attempt_count=0 WHERE rule_revision_id=? AND predicate_result='matched'`, revisionID); err != nil {
		t.Fatal(err)
	}
	if err := handler.dispatchReactiveRules(ctx); err != nil {
		t.Fatal(err)
	}
	if err := testDBQueryRow(s, `SELECT dispatch_status FROM reactive_rule_evaluations WHERE rule_revision_id=? AND predicate_result='matched'`, revisionID).Scan(&dispatch); err != nil || dispatch != "applied" {
		t.Fatalf("duplicate dispatch=%s err=%v", dispatch, err)
	}
	if err := testDBQueryRow(s, `SELECT COUNT(*) FROM object_instances WHERE workspace_id='wks_1' AND title='Follow-up'`).Scan(&followups); err != nil || followups != 1 {
		t.Fatalf("recovered followups=%d err=%v", followups, err)
	}
	if _, err := testDBExec(s, `UPDATE reactive_rule_evaluations SET dispatch_status='rejected',dispatch_attempt_count=3 WHERE rule_revision_id=?`, revisionID); err != nil {
		t.Fatal(err)
	}
	if err := handler.openAutomationCircuitIfThreshold(ctx, "wks_1", ruleID, revisionID, 3); err != nil {
		t.Fatal(err)
	}
	var status, circuit string
	if err := testDBQueryRow(s, `SELECT status,circuit_breaker_status FROM reactive_rules WHERE id=?`, ruleID).Scan(&status, &circuit); err != nil || status != "disabled" || circuit != "open" {
		t.Fatalf("status=%s circuit=%s err=%v", status, circuit, err)
	}
	var disabledEvents int
	if err := testDBQueryRow(s, `SELECT COUNT(*) FROM activities WHERE workspace_id='wks_1' AND event_type='reactive_rule.disabled'`).Scan(&disabledEvents); err != nil || disabledEvents != 1 {
		t.Fatalf("disabled events=%d err=%v", disabledEvents, err)
	}
}

func TestProjectionEventsAndReactiveRulesKeepMultiEffectParentEventsPaired(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, handler, execute := newWorkflowTestRuntime(t)
	_ = handler.Close() // Stop background scheduler before inspecting raw reactiveRuleCandidates.
	execute("cmd_multi_type", "object_type.define", "object_type", nil, map[string]any{"key": "notes", "singular": "Note", "plural": "Notes", "field_schema": map[string]any{"type": "object", "additionalProperties": false}})
	seed := execute("cmd_multi_parent", "object.create", "object_instance", nil, map[string]any{"object_type_key": "notes", "title": "Seed", "values": map[string]any{}})
	if seed.Aggregate == nil || seed.ProjectionSequence == nil {
		t.Fatal("seed receipt is incomplete")
	}
	sequence := *seed.ProjectionSequence
	now := "2026-01-01T00:00:00Z"
	if _, err := testDBExec(s, `INSERT INTO activities VALUES(?,?,?,?,?,?,?,?)`, "act_multi_relation", "wks_1", "cmd_multi_parent", "object_relation", "rel_multi", "relation.linked", `{ "id":"rel_multi" }`, now); err != nil {
		t.Fatal(err)
	}
	if _, err := testDBExec(s, `INSERT INTO projection_events(id,workspace_id,command_id,projection_sequence,aggregate_type,aggregate_id,aggregate_version,payload_hash,payload_json,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)`, "prj_multi_relation", "wks_1", "cmd_multi_parent", sequence+1, "object_relation", "rel_multi", 1, "sha256:multi", `{ "id":"rel_multi" }`, now); err != nil {
		t.Fatal(err)
	}

	page := func(after int64) []struct {
		ID        string `json:"id"`
		EventType string `json:"event_type"`
	} {
		response := request(t, handler, "GET", "/api/v1/workspaces/wks_1/projection/events?after="+strconv.FormatInt(after, 10)+"&limit=1", nil)
		if response.Code != 200 {
			t.Fatalf("projection events status=%d body=%s", response.Code, response.Body.String())
		}
		var body struct {
			Events []struct {
				ID        string `json:"id"`
				EventType string `json:"event_type"`
			} `json:"events"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return body.Events
	}
	first, second := page(sequence-1), page(sequence)
	if len(first) != 1 || first[0].ID == "prj_multi_relation" || first[0].EventType != "object.created" || len(second) != 1 || second[0].ID != "prj_multi_relation" || second[0].EventType != "relation.linked" {
		t.Fatalf("projection pages were not uniquely paired: first=%#v second=%#v", first, second)
	}

	if _, err := testDBExec(s, `INSERT INTO reactive_rules(id,workspace_id,automation_id,rule_key,name,status,current_revision_id,version,activation_event_cursor,circuit_breaker_status,created_at,updated_at,created_by_principal_id,updated_by_principal_id) VALUES(?,?,?,?,?,'active',?,1,?,'closed',?,?,?,?)`, "rule_multi", "wks_1", "auto_multi", "multi", "multi", "revision_multi", strconv.FormatInt(sequence-1, 10), now, now, "dev", "dev"); err != nil {
		t.Fatal(err)
	}
	if _, err := testDBExec(s, `INSERT INTO reactive_rule_revisions(id,workspace_id,rule_id,automation_id,definition_schema_version,definition_hash,requested_actor_json,trigger_json,predicates_json,action_json,idempotency_json,limits_json,created_at,created_by_principal_id) VALUES(?,?,?,?,1,?,'{}',?,'{}','{}','{}',?,?,'dev')`, "revision_multi", "wks_1", "rule_multi", "auto_multi", "sha256:multi", `{"source":"kernel_canonical_event","event_type":"object.created"}`, `{"max_recursion_depth":1}`, now); err != nil {
		t.Fatal(err)
	}
	candidates, err := handler.reactiveRuleCandidates(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 2 {
		t.Fatalf("multi-effect parent must yield one candidate per projection event, got=%d", len(candidates))
	}
	seen := map[string]string{}
	for _, candidate := range candidates {
		seen[candidate.aggregateID] = candidate.eventType
	}
	if seen[seed.Aggregate.ID] != "object.created" || seen["rel_multi"] != "relation.linked" || len(seen) != 2 {
		t.Fatalf("ReactiveRule saw mismatched parent events: %#v", seen)
	}
}

func TestRhizaProjectionEventsAndReactiveRulesKeepMultiEffectParentEventsPaired(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, err := store.OpenRhiza(ctx, rhiza.Config{ClusterID: "projection-pairing", NodeID: "n1", DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler := newTestServer(s)
	defer handler.Close()
	_ = handler.Close() // Stop background scheduler before inspecting raw reactiveRuleCandidates.
	created := request(t, handler, "POST", "/api/v1/workspaces", map[string]any{"name": "Pairing", "key": "pairing", "idempotency_key": "pairing-workspace"})
	if created.Code != 201 {
		t.Fatalf("workspace status=%d body=%s", created.Code, created.Body.String())
	}
	var workspace struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(created.Body.Bytes(), &workspace); err != nil {
		t.Fatal(err)
	}
	sequence, now, one := int64(1), "2026-01-01T00:00:00Z", int64(1)
	if err := s.ApplyStatements(ctx, "rhiza-multi-pairing", []rhiza.SQLStatement{
		{SQL: `INSERT INTO command_ledger(command_id,workspace_id,principal_id,requested_actor_json,effective_actor_json,actor_context_hash,idempotency_key,command_type,target_json,preconditions_json,causation_json,payload_hash,payload_json,outcome,result_json,effective_at,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,'applied',?,?,?)`, Args: []any{"cmd_rhiza_multi_parent", workspace.Data.ID, "dev", `{"type":"user","id":"dev"}`, `{"type":"user","id":"dev"}`, "sha256:multi", "idem_rhiza_multi_parent", "work.submit", `{"aggregate_type":"work_stream","aggregate_id":"wrk_multi"}`, `[]`, `{"source":"api"}`, "sha256:multi", `{}`, `{"command_id":"cmd_rhiza_multi_parent"}`, now, now}, ExpectedRowsAffected: &one},
		{SQL: `INSERT INTO activities VALUES(?,?,?,?,?,?,?,?)`, Args: []any{"act_rhiza_multi_object", workspace.Data.ID, "cmd_rhiza_multi_parent", "object_instance", "obj_rhiza_multi", "object.created", `{"id":"obj_rhiza_multi","title":"Seed"}`, now}, ExpectedRowsAffected: &one},
		{SQL: `INSERT INTO projection_events(id,workspace_id,command_id,projection_sequence,aggregate_type,aggregate_id,aggregate_version,payload_hash,payload_json,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)`, Args: []any{"prj_rhiza_multi_object", workspace.Data.ID, "cmd_rhiza_multi_parent", sequence, "object_instance", "obj_rhiza_multi", 1, "sha256:multi", `{"id":"obj_rhiza_multi","title":"Seed"}`, now}, ExpectedRowsAffected: &one},
		{SQL: `INSERT INTO activities VALUES(?,?,?,?,?,?,?,?)`, Args: []any{"act_rhiza_multi_relation", workspace.Data.ID, "cmd_rhiza_multi_parent", "object_relation", "rel_rhiza_multi", "relation.linked", `{"id":"rel_rhiza_multi"}`, now}, ExpectedRowsAffected: &one},
		{SQL: `INSERT INTO projection_events(id,workspace_id,command_id,projection_sequence,aggregate_type,aggregate_id,aggregate_version,payload_hash,payload_json,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)`, Args: []any{"prj_rhiza_multi_relation", workspace.Data.ID, "cmd_rhiza_multi_parent", sequence + 1, "object_relation", "rel_rhiza_multi", 1, "sha256:multi", `{"id":"rel_rhiza_multi"}`, now}, ExpectedRowsAffected: &one},
		{SQL: `INSERT INTO reactive_rules(id,workspace_id,automation_id,rule_key,name,status,current_revision_id,version,activation_event_cursor,circuit_breaker_status,created_at,updated_at,created_by_principal_id,updated_by_principal_id) VALUES(?,?,?,?,?,'active',?,1,?,'closed',?,?,?,?)`, Args: []any{"rule_rhiza_multi", workspace.Data.ID, "auto_rhiza_multi", "multi", "multi", "revision_rhiza_multi", strconv.FormatInt(sequence-1, 10), now, now, "dev", "dev"}, ExpectedRowsAffected: &one},
		{SQL: `INSERT INTO reactive_rule_revisions(id,workspace_id,rule_id,automation_id,definition_schema_version,definition_hash,requested_actor_json,trigger_json,predicates_json,action_json,idempotency_json,limits_json,created_at,created_by_principal_id) VALUES(?,?,?,?,1,?,'{}',?,'{}','{}','{}',?,?,'dev')`, Args: []any{"revision_rhiza_multi", workspace.Data.ID, "rule_rhiza_multi", "auto_rhiza_multi", "sha256:multi", `{"source":"kernel_canonical_event","event_type":"object.created"}`, `{"max_recursion_depth":1}`, now}, ExpectedRowsAffected: &one},
	}); err != nil {
		t.Fatal(err)
	}
	page := func(after int64) []struct {
		ID        string `json:"id"`
		EventType string `json:"event_type"`
	} {
		response := request(t, handler, "GET", "/api/v1/workspaces/"+workspace.Data.ID+"/projection/events?after="+strconv.FormatInt(after, 10)+"&limit=1", nil)
		if response.Code != 200 {
			t.Fatalf("projection events status=%d body=%s", response.Code, response.Body.String())
		}
		var body struct {
			Events []struct {
				ID        string `json:"id"`
				EventType string `json:"event_type"`
			} `json:"events"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return body.Events
	}
	first, second := page(sequence-1), page(sequence)
	if len(first) != 1 || first[0].ID == "prj_rhiza_multi_relation" || first[0].EventType != "object.created" || len(second) != 1 || second[0].ID != "prj_rhiza_multi_relation" || second[0].EventType != "relation.linked" {
		t.Fatalf("Rhiza projection pages were not uniquely paired: first=%#v second=%#v", first, second)
	}
	candidates, err := handler.reactiveRuleCandidates(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 2 {
		t.Fatalf("Rhiza multi-effect parent must yield one candidate per projection event, got=%d", len(candidates))
	}
	seen := map[string]string{}
	for _, candidate := range candidates {
		seen[candidate.aggregateID] = candidate.eventType
	}
	if seen["obj_rhiza_multi"] != "object.created" || seen["rel_rhiza_multi"] != "relation.linked" || len(seen) != 2 {
		t.Fatalf("Rhiza ReactiveRule saw mismatched parent events: %#v", seen)
	}
}
