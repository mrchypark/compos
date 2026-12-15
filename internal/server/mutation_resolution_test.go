package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/mrchypark/compos/internal/store"
	"github.com/mrchypark/rhiza"
)

func TestMutationResolutionRhiza(t *testing.T) {
	s, err := store.OpenRhiza(context.Background(), rhiza.Config{ClusterID: "resolution", NodeID: "n1", DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h := newTestServer(s)
	defer h.Close()
	workspace := map[string]any{"name": "Resolution", "key": "resolution", "idempotency_key": "workspace-key"}
	check := func(path string, body any, want string) {
		t.Helper()
		r := request(t, h, http.MethodPost, path, body)
		if r.Code != 200 || !bytes.Contains(r.Body.Bytes(), []byte(`"status":"`+want+`"`)) {
			t.Fatalf("%s: %d %s", path, r.Code, r.Body.String())
		}
	}
	wp := "/api/v1/workspace-creation-result"
	check(wp, workspace, "unknown")
	created := request(t, h, http.MethodPost, "/api/v1/workspaces", workspace)
	if created.Code != 201 {
		t.Fatal(created.Body.String())
	}
	var result struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(created.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	check(wp, workspace, "committed")
	check(wp, map[string]any{"name": "Different", "key": "resolution", "idempotency_key": "workspace-key"}, "conflict")
	c := map[string]any{"command_id": "resolve-command", "idempotency_key": "command-key", "workspace_id": result.Data.ID, "requested_actor": map[string]any{"type": "user", "id": "local"}, "command_type": "object_type.define", "target": map[string]any{"aggregate_type": "object_type"}, "preconditions": []any{}, "payload": map[string]any{"key": "things", "singular": "Thing", "plural": "Things", "field_schema": map[string]any{"type": "object"}}, "causation": map[string]any{"source": "api"}}
	cp := "/api/v1/kernel/command-result"
	check(cp, map[string]any{"workspace_id": result.Data.ID, "idempotency_key": "typed-key"}, "unknown")
	check(cp, c, "unknown")
	applied := request(t, h, http.MethodPost, "/api/v1/kernel/commands", c)
	if applied.Code != 200 {
		t.Fatalf("submit: %d %s", applied.Code, applied.Body.String())
	}
	check(cp, c, "committed")
	c["payload"] = map[string]any{"key": "other"}
	check(cp, c, "conflict")
	var ledger, effects int
	if err := s.ReadRow(context.Background(), store.ReadLinearizable, `SELECT (SELECT COUNT(*) FROM command_ledger), (SELECT COUNT(*) FROM object_types)`).Scan(&ledger, &effects); err != nil || ledger != 1 || effects != 1 {
		t.Fatalf("ledger=%d effects=%d err=%v", ledger, effects, err)
	}
}

func TestCommandResolutionPrecisionLegacyAndEffectiveEnvelope(t *testing.T) {
	s, err := store.Open(context.Background(), store.Options{Path: filepath.Join(t.TempDir(), "test.sqlite")})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h := newTestServer(s)
	defer h.Close()
	w := request(t, h, "POST", "/api/v1/workspaces", map[string]any{"name": "Precision", "key": "precision", "idempotency_key": "workspace"})
	var body struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if w.Code != 201 || json.Unmarshal(w.Body.Bytes(), &body) != nil {
		t.Fatalf("workspace %d %s", w.Code, w.Body.String())
	}
	c := map[string]any{"command_id": "precision-command", "idempotency_key": "precision-key", "workspace_id": body.Data.ID, "requested_actor": map[string]any{"type": "user", "id": "local"}, "command_type": "object_type.define", "target": map[string]any{"aggregate_type": "object_type"}, "preconditions": []any{}, "payload": map[string]any{"key": "precision", "singular": "P", "plural": "Ps", "field_schema": map[string]any{"type": "object", "maximum": json.Number("9007199254740992")}}, "causation": map[string]any{"source": "api"}}
	encoded, _ := json.Marshal(c)
	req := httptest.NewRequest("POST", "/api/v1/kernel/commands", bytes.NewReader(encoded))
	req.Header.Set("X-Attempt-ID", "header-attempt")
	r := httptest.NewRecorder()
	h.ServeHTTP(r, req)
	if r.Code != 200 {
		t.Fatalf("submit %d %s", r.Code, r.Body.String())
	}
	resolve := func(want string) {
		t.Helper()
		got := request(t, h, "POST", "/api/v1/kernel/command-result", c)
		if got.Code != 200 || !bytes.Contains(got.Body.Bytes(), []byte(`"status":"`+want+`"`)) {
			t.Fatalf("want %s got %d %s", want, got.Code, got.Body.String())
		}
	}
	resolve("unknown") // original body omitted effective causation header
	c["causation"] = map[string]any{"source": "api", "attempt_id": "header-attempt"}
	resolve("committed")
	c["payload"].(map[string]any)["field_schema"].(map[string]any)["maximum"] = json.Number("9007199254740993")
	resolve("conflict")
	if got := request(t, h, "POST", "/api/v1/kernel/commands", c); got.Code != 409 {
		t.Fatalf("precision replay %d %s", got.Code, got.Body.String())
	}
	c["payload"].(map[string]any)["field_schema"].(map[string]any)["maximum"] = json.Number("9007199254740992")
	if _, err := s.DB().Exec(`UPDATE command_ledger SET payload_hash='sha256:legacy' WHERE command_id='precision-command'`); err != nil {
		t.Fatal(err)
	}
	resolve("unknown")
	c["command_id"] = "cmd_typed_synthetic"
	c["idempotency_key"] = "typed-key"
	c["payload"].(map[string]any)["key"] = "typed-precision"
	if got := request(t, h, "POST", "/api/v1/kernel/commands", c); got.Code != 200 {
		t.Fatalf("typed fixture %d %s", got.Code, got.Body.String())
	}
	resolve("unknown")
}
