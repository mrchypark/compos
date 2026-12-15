package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/mrchypark/compos/internal/store"
)

func TestProjectionSnapshotConcurrentUpdates(t *testing.T) {
	db, err := store.Open(context.Background(), store.Options{Path: filepath.Join(t.TempDir(), "snapshot.sqlite")})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	handler := newTestServer(db)
	defer handler.Close()
	workspaceResponse := request(t, handler, "POST", "/api/v1/workspaces", map[string]any{"name": "Snapshot", "key": "snapshot", "idempotency_key": "snapshot"})
	var workspace struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(workspaceResponse.Body.Bytes(), &workspace); err != nil || workspace.Data.ID == "" {
		t.Fatalf("workspace: %s %v", workspaceResponse.Body.String(), err)
	}
	id := workspace.Data.ID
	command := map[string]any{"command_id": "type", "idempotency_key": "type", "workspace_id": id, "requested_actor": map[string]any{"type": "user", "id": "dev"}, "command_type": "object_type.define", "target": map[string]any{"aggregate_type": "object_type", "aggregate_id": nil}, "preconditions": []any{}, "payload": map[string]any{"key": "orders", "singular": "Order", "plural": "Orders", "field_schema": map[string]any{"type": "object"}}, "causation": map[string]any{"source": "api", "attempt_id": nil, "event_id": nil}}
	if r := request(t, handler, "POST", "/api/v1/kernel/commands", command); r.Code != 200 {
		t.Fatal(r.Body.String())
	}
	var typeID string
	if err := db.DB().QueryRow(`SELECT id FROM object_types WHERE workspace_id=?`, id).Scan(&typeID); err != nil {
		t.Fatal(err)
	}
	collection := "/api/v1/workspaces/" + id + "/object-types/" + typeID + "/objects"
	if r := request(t, handler, "POST", collection, map[string]any{"title": "1", "values": map[string]any{}, "idempotency_key": "create"}); r.Code != 200 {
		t.Fatal(r.Body.String())
	}
	var objectID string
	var base int64
	if err := db.DB().QueryRow(`SELECT id FROM object_instances WHERE workspace_id=?`, id).Scan(&objectID); err != nil {
		t.Fatal(err)
	}
	if err := db.DB().QueryRow(`SELECT MAX(projection_sequence) FROM projection_events WHERE workspace_id=?`, id).Scan(&base); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		for version := 2; version <= 31; version++ {
			r := request(t, handler, http.MethodPatch, collection+"/"+objectID, map[string]any{"title": fmt.Sprint(version), "idempotency_key": fmt.Sprint(version), "expected_version": version - 1})
			if r.Code != 200 {
				done <- fmt.Errorf("update %d: %d %s", version, r.Code, r.Body.String())
				return
			}
		}
		done <- nil
	}()
	for i := 0; i < 80; i++ {
		r := request(t, handler, "GET", "/api/v1/workspaces/"+id+"/projection/snapshot", nil)
		var body struct {
			Snapshot struct {
				Sequence int64 `json:"projection_sequence"`
				Objects  []struct {
					Version int64  `json:"version"`
					Title   string `json:"title"`
				} `json:"objects"`
			} `json:"snapshot"`
		}
		if r.Code != 200 {
			<-done
			t.Fatalf("snapshot: %d %s", r.Code, r.Body.String())
		}
		if err := json.Unmarshal(r.Body.Bytes(), &body); err != nil {
			<-done
			t.Fatal(err)
		}
		if len(body.Snapshot.Objects) != 1 {
			<-done
			t.Fatalf("objects: %s", r.Body.String())
		}
		obj := body.Snapshot.Objects[0]
		if body.Snapshot.Sequence != base+obj.Version-1 || obj.Title != fmt.Sprint(obj.Version) {
			<-done
			t.Fatalf("inconsistent snapshot: %s", r.Body.String())
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestProjectionSnapshotSequenceReadError(t *testing.T) {
	db, err := store.Open(context.Background(), store.Options{Path: filepath.Join(t.TempDir(), "snapshot.sqlite")})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	handler := newTestServer(db)
	defer handler.Close()
	if _, err := db.DB().Exec(`ALTER TABLE projection_events RENAME TO unavailable_projection_events`); err != nil {
		t.Fatal(err)
	}
	r := request(t, handler, "GET", "/api/v1/workspaces/w/projection/snapshot", nil)
	if r.Code < 500 {
		t.Fatalf("sequence error hidden: %d %s", r.Code, r.Body.String())
	}
	if _, err := db.DB().Exec(`ALTER TABLE unavailable_projection_events RENAME TO projection_events`); err != nil {
		t.Fatal(err)
	}
	r = request(t, handler, "GET", "/api/v1/workspaces/w/projection/snapshot", nil)
	if r.Code != http.StatusOK {
		t.Fatalf("retry after recovery: %d %s", r.Code, r.Body.String())
	}
}
