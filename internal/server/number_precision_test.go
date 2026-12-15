package server

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/compos/internal/store"
	"github.com/mrchypark/rhiza"
)

func TestObjectNumbersPreservedAcrossWritePaths(t *testing.T) {
	for _, mode := range []string{"sqlite", "rhiza"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			var s *store.Store
			var err error
			if mode == "sqlite" {
				s, err = store.Open(ctx, store.Options{Path: filepath.Join(t.TempDir(), "db.sqlite")})
			} else {
				s, err = store.OpenRhiza(ctx, rhiza.Config{ClusterID: "precision-write", NodeID: "n1", DataDir: t.TempDir()})
			}
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			h := newTestServer(s)
			defer h.Close()
			w := request(t, h, "POST", "/api/v1/workspaces", map[string]any{"name": "Precision", "key": "precision", "idempotency_key": "workspace"})
			var wb struct {
				Data struct {
					ID string `json:"id"`
				} `json:"data"`
			}
			if w.Code != 201 || json.Unmarshal(w.Body.Bytes(), &wb) != nil {
				t.Fatalf("workspace %d %s", w.Code, w.Body.String())
			}
			base := map[string]any{"workspace_id": wb.Data.ID, "requested_actor": map[string]any{"type": "user", "id": "local"}, "preconditions": []any{}, "causation": map[string]any{"source": "api"}}
			base["command_id"], base["idempotency_key"], base["command_type"] = "precision-type", "precision-type", "object_type.define"
			base["target"] = map[string]any{"aggregate_type": "object_type"}
			base["payload"] = map[string]any{"key": "items", "singular": "Item", "plural": "Items", "field_schema": map[string]any{"type": "object", "additionalProperties": true}}
			defined := request(t, h, "POST", "/api/v1/kernel/commands", base)
			if defined.Code != 200 {
				t.Fatalf("define %d %s", defined.Code, defined.Body.String())
			}
			var typ string
			if err := s.ReadRow(ctx, store.ReadLinearizable, `SELECT id FROM object_types WHERE workspace_id=? AND key='items'`, wb.Data.ID).Scan(&typ); err != nil {
				t.Fatal(err)
			}
			base["command_id"], base["idempotency_key"], base["command_type"] = "precision-normal", "precision-normal", "object.create"
			base["target"] = map[string]any{"aggregate_type": "object_instance"}
			base["payload"] = map[string]any{"object_type_key": "items", "title": "normal", "values": map[string]any{"n": json.Number("9007199254740993")}}
			general := request(t, h, "POST", "/api/v1/kernel/commands", base)
			if general.Code != 200 {
				t.Fatalf("normal %d %s", general.Code, general.Body.String())
			}
			typed := request(t, h, "POST", "/api/v1/workspaces/"+wb.Data.ID+"/object-types/"+typ+"/objects", map[string]any{"title": "typed", "idempotency_key": "precision-typed", "values": map[string]any{"n": json.Number("9007199254740993")}})
			if typed.Code != 200 {
				t.Fatalf("typed %d %s", typed.Code, typed.Body.String())
			}
			for _, title := range []string{"normal", "typed"} {
				var payload string
				if err := s.ReadRow(ctx, store.ReadLinearizable, `SELECT payload_json FROM object_instances WHERE workspace_id=? AND title=?`, wb.Data.ID, title).Scan(&payload); err != nil || !strings.Contains(payload, `9007199254740993`) {
					t.Fatalf("%s payload=%s err=%v", title, payload, err)
				}
			}
		})
	}
}
