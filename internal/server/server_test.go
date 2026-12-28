package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/mrchypark/compos/internal/store"
	"github.com/mrchypark/rhiza"
)

func testDBExec(s *store.Store, query string, args ...any) (any, error) {
	return nil, s.Exec(context.Background(), "test-"+uuid.NewString(), query, args...)
}

func testDBQueryRow(s *store.Store, query string, args ...any) store.Row {
	return s.ReadRow(context.Background(), store.ReadLinearizable, query, args...)
}

func testDBQuery(s *store.Store, query string, args ...any) (store.Rows, error) {
	return s.ReadRows(context.Background(), store.ReadLinearizable, query, args...)
}

func TestHTTPWorkspaceRegistryAndCommandCompatibility(t *testing.T) {
	t.Parallel()
	s, err := store.OpenLocalRhiza(context.Background(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler := newTestServer(s)
	workspace := request(t, handler, "POST", "/api/v1/workspaces", map[string]any{"name": "One", "key": "one", "idempotency_key": "idem_workspace"})
	if workspace.Code != http.StatusCreated {
		t.Fatalf("workspace status=%d body=%s", workspace.Code, workspace.Body.String())
	}
	var created map[string]any
	_ = json.Unmarshal(workspace.Body.Bytes(), &created)
	createdData := created["data"].(map[string]any)
	workspaceID := createdData["id"].(string)
	if createdData["workspace_id"] != workspaceID || createdData["created"] != true || createdData["status"] != "created" || createdData["created_at"] == "" {
		t.Fatalf("incomplete workspace response: %#v", createdData)
	}
	duplicate := request(t, handler, "POST", "/api/v1/workspaces", map[string]any{"name": "One", "key": "one", "idempotency_key": "idem_workspace"})
	if duplicate.Code != http.StatusOK || !bytes.Contains(duplicate.Body.Bytes(), []byte(`"created":false`)) || !bytes.Contains(duplicate.Body.Bytes(), []byte(`"status":"duplicate"`)) {
		t.Fatalf("duplicate status=%d body=%s", duplicate.Code, duplicate.Body.String())
	}
	conflict := request(t, handler, "POST", "/api/v1/workspaces", map[string]any{"name": "Two", "key": "ONE", "idempotency_key": "idem_other"})
	if conflict.Code != http.StatusConflict || !bytes.Contains(conflict.Body.Bytes(), []byte(`"code":"workspace_key_conflict"`)) {
		t.Fatalf("key conflict status=%d body=%s", conflict.Code, conflict.Body.String())
	}
	adapterPath := "/api/v1/workspaces/" + workspaceID + "/adapter/inbound-events"
	adapterBody := map[string]any{"adapter_id": " slack ", "inbound_event_id": " evt_1 ", "payload": map[string]any{"value": 1}}
	firstAdapter := request(t, handler, "POST", adapterPath, adapterBody)
	secondAdapter := request(t, handler, "POST", adapterPath, adapterBody)
	conflictingAdapter := request(t, handler, "POST", adapterPath, map[string]any{"adapter_id": "slack", "inbound_event_id": "evt_1", "payload": map[string]any{"value": 2}})
	invalidAdapter := request(t, handler, "POST", adapterPath, map[string]any{"adapter_id": "", "inbound_event_id": "evt_2", "payload": map[string]any{}})
	if firstAdapter.Code != http.StatusAccepted || secondAdapter.Code != http.StatusOK || conflictingAdapter.Code != http.StatusConflict || invalidAdapter.Code != http.StatusBadRequest {
		t.Fatalf("adapter statuses=%d,%d,%d,%d", firstAdapter.Code, secondAdapter.Code, conflictingAdapter.Code, invalidAdapter.Code)
	}
	if !bytes.Equal(firstAdapter.Body.Bytes(), secondAdapter.Body.Bytes()) {
		t.Fatalf("idempotent adapter response changed: first=%s second=%s", firstAdapter.Body.String(), secondAdapter.Body.String())
	}
	var types, revisions, definitions, objects, relations, slots, indexes, requests int
	err = testDBQueryRow(s, `SELECT (SELECT COUNT(*) FROM object_types WHERE workspace_id=?), (SELECT COUNT(*) FROM object_type_schema_revisions WHERE workspace_id=?), (SELECT COUNT(*) FROM relation_definitions WHERE workspace_id=?), (SELECT COUNT(*) FROM object_instances WHERE workspace_id=?), (SELECT COUNT(*) FROM object_relations WHERE workspace_id=?), (SELECT COUNT(*) FROM relation_cardinality_slots WHERE workspace_id=?), (SELECT COUNT(*) FROM object_field_index WHERE workspace_id=?), (SELECT COUNT(*) FROM workspace_creation_requests WHERE workspace_id=?)`, workspaceID, workspaceID, workspaceID, workspaceID, workspaceID, workspaceID, workspaceID, workspaceID).Scan(&types, &revisions, &definitions, &objects, &relations, &slots, &indexes, &requests)
	if err != nil || types != 0 || revisions != 0 || definitions != 0 || objects != 0 || relations != 0 || slots != 0 || indexes != 0 || requests != 1 {
		t.Fatalf("workspace contents=%d,%d,%d,%d,%d,%d,%d,%d err=%v", types, revisions, definitions, objects, relations, slots, indexes, requests, err)
	}
	for _, field := range []string{"workspace_company_object_instance_id", "works_for_relation_definition_id", "creator_person_object_instance_id", "works_for_object_relation_id"} {
		if _, exists := createdData[field]; exists {
			t.Fatalf("unexpected response field %q: %v", field, createdData)
		}
	}
	registry := request(t, handler, "GET", "/api/v1/kernel/command-registry", nil)
	if registry.Code != 200 {
		t.Fatal(registry.Body.String())
	}
	if bytes.Contains(registry.Body.Bytes(), []byte(`task.create`)) || bytes.Contains(registry.Body.Bytes(), []byte(`task_submission`)) {
		t.Fatalf("legacy task command remains: %s", registry.Body.String())
	}
	command := map[string]any{"command_id": "cmd_1", "idempotency_key": "idem_1", "workspace_id": workspaceID, "requested_actor": map[string]any{"type": "user", "id": "dev"}, "command_type": "object_type.define", "target": map[string]any{"aggregate_type": "object_type", "aggregate_id": nil}, "preconditions": []any{}, "payload": map[string]any{"key": "orders", "singular": "Order", "plural": "Orders", "field_schema": map[string]any{"type": "object"}}, "causation": map[string]any{"source": "api", "attempt_id": nil, "event_id": nil}}
	response := request(t, handler, "POST", "/api/v1/kernel/commands", command)
	if response.Code != 200 {
		t.Fatalf("command status=%d body=%s", response.Code, response.Body.String())
	}
	if !bytes.Contains(response.Body.Bytes(), []byte(`"outcome":"applied"`)) {
		t.Fatal(response.Body.String())
	}
	var typeID string
	if err := testDBQueryRow(s, `SELECT id FROM object_types WHERE workspace_id=? AND key='orders'`, workspaceID).Scan(&typeID); err != nil {
		t.Fatal(err)
	}
	collection := "/api/v1/workspaces/" + workspaceID + "/object-types/" + typeID + "/objects"
	createdObject := request(t, handler, http.MethodPost, collection, map[string]any{"title": "Order", "values": map[string]any{}, "idempotency_key": "order-create"})
	if createdObject.Code != http.StatusOK || !bytes.Contains(createdObject.Body.Bytes(), []byte(`"outcome":"applied"`)) {
		t.Fatalf("create object: %d %s", createdObject.Code, createdObject.Body.String())
	}
	var objectID string
	if err := testDBQueryRow(s, `SELECT id FROM object_instances WHERE workspace_id=? AND object_type_id=?`, workspaceID, typeID).Scan(&objectID); err != nil {
		t.Fatal(err)
	}
	read := request(t, handler, http.MethodGet, "/api/v1/workspaces/"+workspaceID+"/objects/"+objectID, nil)
	updated := request(t, handler, http.MethodPatch, collection+"/"+objectID, map[string]any{"title": "Updated", "idempotency_key": "order-update", "expected_version": 1})
	archived := request(t, handler, http.MethodDelete, collection+"/"+objectID, map[string]any{"idempotency_key": "order-delete", "expected_version": 2})
	if read.Code != http.StatusOK || !bytes.Contains(read.Body.Bytes(), []byte(`"title":"Order"`)) || updated.Code != http.StatusOK || archived.Code != http.StatusOK {
		t.Fatalf("object CRUD: read=%d %s update=%d %s delete=%d %s", read.Code, read.Body.String(), updated.Code, updated.Body.String(), archived.Code, archived.Body.String())
	}
	command["command_id"], command["idempotency_key"] = "cmd_2", "idem_2"
	command["payload"] = map[string]any{"key": "invoices", "singular": "Invoice", "plural": "Invoices", "field_schema": map[string]any{"type": "object"}}
	if second := request(t, handler, "POST", "/api/v1/kernel/commands", command); second.Code != http.StatusOK {
		t.Fatalf("second command status=%d body=%s", second.Code, second.Body.String())
	}
	events := request(t, handler, "GET", "/api/v1/workspaces/"+workspaceID+"/projection/events?after=0&limit=1", nil)
	if events.Code != http.StatusOK || !bytes.Contains(events.Body.Bytes(), []byte(`"workspace_id":"`+workspaceID+`"`)) || !bytes.Contains(events.Body.Bytes(), []byte(`"event_type":"object_type.defined"`)) {
		t.Fatalf("projection events status=%d body=%s", events.Code, events.Body.String())
	}
	var eventPage struct {
		Events []any `json:"events"`
	}
	if err := json.Unmarshal(events.Body.Bytes(), &eventPage); err != nil || len(eventPage.Events) != 1 {
		t.Fatalf("projection limit was not honored: err=%v body=%s", err, events.Body.String())
	}
	surface := request(t, handler, "GET", "/api/v1/workspaces/"+workspaceID+"/command-surface", nil)
	if bytes.Contains(surface.Body.Bytes(), []byte(`"templates"`)) || bytes.Contains(surface.Body.Bytes(), []byte(`object_type.template_set`)) {
		t.Fatalf("retired presentation contract exposed: %s", surface.Body.String())
	}
	if surface.Code != 200 || !bytes.Contains(surface.Body.Bytes(), []byte(`"workspace_id":"`+workspaceID+`"`)) || !bytes.Contains(surface.Body.Bytes(), []byte(`"key":"orders"`)) || !bytes.Contains(surface.Body.Bytes(), []byte(`"kind":"object_type"`)) || !bytes.Contains(surface.Body.Bytes(), []byte(`"object_type_id":`)) || !bytes.Contains(surface.Body.Bytes(), []byte(`"commands":["create","get"]`)) || !bytes.Contains(surface.Body.Bytes(), []byte(`"relations":[]`)) {
		t.Fatalf("surface status=%d body=%s", surface.Code, surface.Body.String())
	}
}

func TestRhizaWorkspaceCreationIsAtomicIdempotentAndConcurrent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, err := store.OpenRhiza(ctx, rhiza.Config{ClusterID: "workspace-api-test", NodeID: "n1", DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler := newTestServer(s)
	defer handler.Close()

	created := request(t, handler, "POST", "/api/v1/workspaces", map[string]any{"name": "One", "key": "one", "idempotency_key": "idem_one"})
	duplicate := request(t, handler, "POST", "/api/v1/workspaces", map[string]any{"name": "One", "key": "one", "idempotency_key": "idem_one"})
	idempotencyConflict := request(t, handler, "POST", "/api/v1/workspaces", map[string]any{"name": "Changed", "key": "changed", "idempotency_key": "idem_one"})
	keyConflict := request(t, handler, "POST", "/api/v1/workspaces", map[string]any{"name": "Other", "key": "one", "idempotency_key": "idem_other"})
	if created.Code != http.StatusCreated || duplicate.Code != http.StatusOK || idempotencyConflict.Code != http.StatusConflict || keyConflict.Code != http.StatusConflict {
		t.Fatalf("workspace statuses=%d,%d,%d,%d bodies=%s | %s", created.Code, duplicate.Code, idempotencyConflict.Code, keyConflict.Code, idempotencyConflict.Body.String(), keyConflict.Body.String())
	}
	var body map[string]any
	if err := json.Unmarshal(created.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	workspaceID := body["data"].(map[string]any)["id"].(string)
	var types, revisions, definitions, objects, relations, slots, indexes, requests int
	err = s.ReadRow(ctx, store.ReadLinearizable, `SELECT
		(SELECT COUNT(*) FROM object_types WHERE workspace_id=?),
		(SELECT COUNT(*) FROM object_type_schema_revisions WHERE workspace_id=?),
		(SELECT COUNT(*) FROM relation_definitions WHERE workspace_id=?),
		(SELECT COUNT(*) FROM object_instances WHERE workspace_id=?),
		(SELECT COUNT(*) FROM object_relations WHERE workspace_id=?),
		(SELECT COUNT(*) FROM relation_cardinality_slots WHERE workspace_id=?),
		(SELECT COUNT(*) FROM object_field_index WHERE workspace_id=?),
		(SELECT COUNT(*) FROM workspace_creation_requests WHERE workspace_id=?)`, workspaceID, workspaceID, workspaceID, workspaceID, workspaceID, workspaceID, workspaceID, workspaceID).Scan(&types, &revisions, &definitions, &objects, &relations, &slots, &indexes, &requests)
	if err != nil || types != 0 || revisions != 0 || definitions != 0 || objects != 0 || relations != 0 || slots != 0 || indexes != 0 || requests != 1 {
		t.Fatalf("workspace contents=%d,%d,%d,%d,%d,%d,%d,%d err=%v", types, revisions, definitions, objects, relations, slots, indexes, requests, err)
	}
	commandResponse := request(t, handler, "POST", "/api/v1/kernel/commands", map[string]any{
		"command_id": "cmd_workspace_rhiza", "idempotency_key": "idem_workspace_rhiza", "workspace_id": workspaceID,
		"requested_actor": map[string]any{"type": "user", "id": "dev"}, "command_type": "object_type.define",
		"target": map[string]any{"aggregate_type": "object_type", "aggregate_id": nil}, "preconditions": []any{},
		"payload":   map[string]any{"key": "orders", "singular": "Order", "plural": "Orders", "field_schema": map[string]any{"type": "object"}},
		"causation": map[string]any{"source": "api", "attempt_id": nil, "event_id": nil},
	})
	if commandResponse.Code != http.StatusOK || !bytes.Contains(commandResponse.Body.Bytes(), []byte(`"outcome":"applied"`)) {
		t.Fatalf("command after workspace creation status=%d body=%s", commandResponse.Code, commandResponse.Body.String())
	}

	statuses := make(chan int, 8)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			response := request(t, handler, "POST", "/api/v1/workspaces", map[string]any{"name": "Concurrent", "key": "concurrent", "idempotency_key": fmt.Sprintf("concurrent-%d", i)})
			statuses <- response.Code
		}(i)
	}
	wg.Wait()
	close(statuses)
	winners, conflicts := 0, 0
	for status := range statuses {
		if status == http.StatusCreated {
			winners++
		} else if status == http.StatusConflict {
			conflicts++
		}
	}
	var concurrentWorkspaces int
	if err := s.ReadRow(ctx, store.ReadLinearizable, `SELECT COUNT(*) FROM workspaces WHERE key='concurrent'`).Scan(&concurrentWorkspaces); err != nil || winners != 1 || conflicts != 7 || concurrentWorkspaces != 1 {
		t.Fatalf("concurrent winners=%d conflicts=%d workspaces=%d err=%v", winners, conflicts, concurrentWorkspaces, err)
	}

	statuses = make(chan int, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			statuses <- request(t, handler, "POST", "/api/v1/workspaces", map[string]any{"name": "Same", "key": "same", "idempotency_key": "same"}).Code
		}()
	}
	wg.Wait()
	close(statuses)
	winners, duplicates := 0, 0
	for status := range statuses {
		if status == http.StatusCreated {
			winners++
		} else if status == http.StatusOK {
			duplicates++
		}
	}
	var sameWorkspaces, sameRequests int
	err = s.ReadRow(ctx, store.ReadLinearizable, `SELECT (SELECT COUNT(*) FROM workspaces WHERE key='same'), (SELECT COUNT(*) FROM workspace_creation_requests WHERE idempotency_key='same')`).Scan(&sameWorkspaces, &sameRequests)
	if err != nil || winners != 1 || duplicates != 7 || sameWorkspaces != 1 || sameRequests != 1 {
		t.Fatalf("concurrent idempotency winners=%d duplicates=%d workspaces=%d requests=%d err=%v", winners, duplicates, sameWorkspaces, sameRequests, err)
	}
}

func TestWorkspaceCreationRollsBackOnRequestFailure(t *testing.T) {
	t.Parallel()
	s, err := store.OpenLocalRhiza(context.Background(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := testDBExec(s, `CREATE TRIGGER fail_workspace_request BEFORE INSERT ON workspace_creation_requests BEGIN SELECT RAISE(ABORT, 'test failure'); END`); err != nil {
		t.Fatal(err)
	}
	handler := newTestServer(s)
	defer handler.Close()
	response := request(t, handler, http.MethodPost, "/api/v1/workspaces", map[string]any{"name": "Rollback", "key": "rollback", "idempotency_key": "rollback"})
	var count int
	if err := testDBQueryRow(s, `SELECT COUNT(*) FROM workspaces WHERE key='rollback'`).Scan(&count); err != nil || response.Code != http.StatusInternalServerError || count != 0 {
		t.Fatalf("rollback status=%d workspaces=%d err=%v", response.Code, count, err)
	}
}

func TestInternalObjectReadRouteIsNotExposed(t *testing.T) {
	t.Parallel()
	_, handler, _ := newWorkflowTestRuntime(t)
	workspace := "wks_1"

	body := map[string]any{"namespace": workspace, "objectType": "orders", "schemaDigest": "ignored", "resourceId": "obj_1"}
	if response := request(t, handler, http.MethodPost, "/internal/v1/objects:read", body); response.Code != http.StatusNotFound {
		t.Fatalf("unauthenticated internal object read status=%d body=%s", response.Code, response.Body.String())
	}
	if response := request(t, handler, http.MethodPost, "/internal/v1/objects:read", map[string]any{"namespace": "another-workspace", "objectType": "orders", "schemaDigest": "ignored", "resourceId": "obj_1"}); response.Code != http.StatusNotFound {
		t.Fatalf("cross-workspace internal object read status=%d body=%s", response.Code, response.Body.String())
	}
}

func request(t *testing.T, h http.Handler, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var encoded []byte
	if body != nil {
		encoded, _ = json.Marshal(body)
	}
	r := httptest.NewRequest(method, path, bytes.NewReader(encoded))
	if body != nil {
		r.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestExternalKnowledgeBoundary(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db, err := store.OpenLocalRhiza(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	handler := newTestServer(db)
	defer handler.Close()
	response := request(t, handler, "POST", "/api/v1/workspaces", map[string]any{"name": "External", "key": "external", "idempotency_key": "external"})
	var created struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &created); err != nil || created.Data.ID == "" {
		t.Fatalf("workspace: %s err=%v", response.Body.String(), err)
	}
	workspace := created.Data.ID
	for _, path := range []string{"knowledge", "knowledge/core/legacy", "knowledge/proposals", "ontology/traverse", "ontology/reachable-node-ids", "ontology/groundings"} {
		result := request(t, handler, "GET", "/api/v1/workspaces/"+workspace+"/"+path, nil)
		if result.Code != http.StatusNotFound {
			t.Fatalf("%s: status=%d body=%s", path, result.Code, result.Body.String())
		}
	}
	health := request(t, handler, "GET", "/api/v1/health", nil)
	if health.Code != 200 || bytes.Contains(health.Body.Bytes(), []byte("knowledge_projection")) {
		t.Fatalf("health: %s", health.Body.String())
	}
	snapshot := request(t, handler, "GET", "/api/v1/workspaces/"+workspace+"/projection/snapshot", nil)
	var body struct {
		Snapshot map[string]any `json:"snapshot"`
	}
	if err := json.Unmarshal(snapshot.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if _, exists := body.Snapshot["knowledge"]; exists || body.Snapshot["schema_version"] != float64(3) || body.Snapshot["data_hash"] != sha([]byte(canonical(map[string]any{"objects": body.Snapshot["objects"]}))) {
		t.Fatalf("snapshot: %s", snapshot.Body.String())
	}
}

type commitAfterFirstRead struct {
	*store.Store
	commit func()
}

func (db *commitAfterFirstRead) ReadRow(ctx context.Context, consistency store.ReadConsistency, query string, args ...any) store.Row {
	row := db.Store.ReadRow(ctx, consistency, query, args...)
	if db.commit != nil {
		db.commit()
		db.commit = nil
	}
	return row
}

func TestRhizaWorkspaceCreationConcurrentReplay(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db, err := store.OpenRhiza(ctx, rhiza.Config{ClusterID: "workspace-replay", NodeID: "n1", DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	create := func(s workspaceRhizaStore) (any, bool, error) {
		const payload = `{"name":"Same","key":"same","idempotency_key":"same"}`
		return createWorkspaceRhiza(ctx, s, "local", "Same", "same", "", "same", payload, sha([]byte(payload)))
	}
	var winner any
	// Rhiza materializes the first read before Scan. Commit the winner after
	// that snapshot but before the losing caller can issue its next read.
	loser := &commitAfterFirstRead{Store: db, commit: func() {
		var created bool
		winner, created, err = create(db)
		if err != nil || !created {
			t.Fatalf("winner created=%v err=%v", created, err)
		}
	}}
	replay, created, err := create(loser)
	if err != nil || created || winner == nil {
		t.Fatalf("replay created=%v err=%v", created, err)
	}
	if canonical(replay) != canonical(winner) {
		t.Fatalf("replay=%v winner=%v", replay, winner)
	}
}
