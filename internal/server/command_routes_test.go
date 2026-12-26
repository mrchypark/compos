package server

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/mrchypark/compos/internal/kernel"
)

func TestFixedCommandRoutes(t *testing.T) {
	t.Parallel()
	db, handler, _ := newWorkflowTestRuntime(t)
	for _, d := range kernel.Registry() {
		t.Run(d.WireName, func(t *testing.T) {
			path := "/api/v1/workspaces/wks_1/commands/" + d.WireName
			res := request(t, handler, http.MethodPost, path, map[string]any{"workspace_id": "wks_1", "command_type": "different.command"})
			if res.Code != http.StatusBadRequest {
				t.Fatalf("mismatch: %d %s", res.Code, res.Body.String())
			}
		})
	}
	for _, name := range []string{"function.record_result", "agent.record_result", "workflow.complete", "work.record_deadline", "unknown"} {
		res := request(t, handler, http.MethodPost, "/api/v1/workspaces/wks_1/commands/"+name, map[string]any{})
		if res.Code != http.StatusNotFound {
			t.Fatalf("internal route %s: %d", name, res.Code)
		}
	}
	deadline := request(t, handler, http.MethodPost, "/api/v1/kernel/commands", map[string]any{"command_type": "work.record_deadline", "causation": map[string]any{"source": "scheduler"}})
	if deadline.Code != http.StatusForbidden {
		t.Fatalf("scheduler command through public endpoint: %d %s", deadline.Code, deadline.Body.String())
	}
	command := map[string]any{"command_id": "cmd_fixed", "idempotency_key": "idem_fixed", "workspace_id": "wks_1", "target": map[string]any{"aggregate_type": "object_type"}, "preconditions": []any{}, "payload": map[string]any{"key": "fixed", "singular": "Fixed", "plural": "Fixeds", "field_schema": map[string]any{"type": "object"}}, "causation": map[string]any{"source": "api"}}
	path := "/api/v1/workspaces/wks_1/commands/object_type.define"
	command["workspace_id"] = "wks_other"
	mismatch := request(t, handler, http.MethodPost, path, command)
	if mismatch.Code != http.StatusBadRequest || !strings.Contains(mismatch.Body.String(), "workspace_id does not match") {
		t.Fatalf("workspace mismatch: %d %s", mismatch.Code, mismatch.Body.String())
	}
	delete(command, "workspace_id")
	missing := request(t, handler, http.MethodPost, path, command)
	if missing.Code != http.StatusBadRequest {
		t.Fatalf("missing workspace: %d %s", missing.Code, missing.Body.String())
	}
	command["workspace_id"] = "wks_1"
	command["target"] = map[string]any{"aggregate_type": "work_stream"}
	invalidTarget := request(t, handler, http.MethodPost, path, command)
	if invalidTarget.Code != http.StatusBadRequest {
		t.Fatalf("invalid kernel target: %d %s", invalidTarget.Code, invalidTarget.Body.String())
	}
	command["target"] = map[string]any{"aggregate_type": "object_type"}
	first := request(t, handler, http.MethodPost, path, command)
	second := request(t, handler, http.MethodPost, path, command)
	if first.Code != http.StatusOK || second.Code != http.StatusOK {
		t.Fatalf("replay: %d %s; %d %s", first.Code, first.Body.String(), second.Code, second.Body.String())
	}
	var a, b map[string]json.RawMessage
	if json.Unmarshal(first.Body.Bytes(), &a) != nil || json.Unmarshal(second.Body.Bytes(), &b) != nil || string(a["outcome"]) != `"applied"` || string(b["outcome"]) != `"duplicate"` || string(a["command_id"]) != string(b["command_id"]) || string(a["projection"]) != string(b["projection"]) {
		t.Fatalf("receipts: %s; %s", first.Body.String(), second.Body.String())
	}
	command["payload"] = map[string]any{"key": "other", "singular": "Other", "plural": "Others", "field_schema": map[string]any{"type": "object"}}
	conflict := request(t, handler, http.MethodPost, path, command)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("conflict: %d %s", conflict.Code, conflict.Body.String())
	}
	var count int
	if err := testDBQueryRow(db, `SELECT COUNT(*) FROM command_ledger WHERE command_id='cmd_fixed'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("ledger count=%d err=%v", count, err)
	}
}

func TestNormalMoveRejectsForce(t *testing.T) {
	t.Parallel()
	_, handler, _ := newWorkflowTestRuntime(t)
	for _, tc := range []struct {
		path string
		body any
	}{
		{"/api/v1/workspaces/wks_1/commands/object.move", map[string]any{"workspace_id": "wks_1", "payload": map[string]any{"to_state": "done", "force": true}}},
		{"/api/v1/kernel/commands", map[string]any{"command_type": "object.move", "payload": map[string]any{"to_state": "done", "force": true}}},
		{"/api/v1/workspaces/wks_1/object-types/type/objects/object/transition", map[string]any{"idempotency_key": "x", "expected_version": 1, "to_state": "done", "force": true}},
	} {
		res := request(t, handler, http.MethodPost, tc.path, tc.body)
		if res.Code != http.StatusBadRequest {
			t.Errorf("%s: %d %s", tc.path, res.Code, res.Body.String())
		}
	}
	duplicate := authRequestRaw(t, handler, http.MethodPost, "/api/v1/workspaces/wks_1/commands/object.move", "", `{"workspace_id":"wks_1","payload":{"force":"invalid","force":true}}`)
	if duplicate.Code != http.StatusBadRequest || !strings.Contains(duplicate.Body.String(), "force is not allowed") {
		t.Fatalf("duplicate force: %d %s", duplicate.Code, duplicate.Body.String())
	}
}
