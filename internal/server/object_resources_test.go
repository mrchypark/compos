package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestObjectKeyRoutes(t *testing.T) {
	t.Parallel()
	db, handler, execute := newWorkflowTestRuntime(t)
	typ := execute("key_route_type", "object_type.define", "object_type", nil, map[string]any{"key": "key_items", "singular": "Item", "plural": "Items", "field_schema": map[string]any{"type": "object", "state_machine": map[string]any{"initial": "open", "transitions": map[string]any{"open": []any{"done"}, "done": []any{}}}}})
	execute("key_route_other", "object_type.define", "object_type", nil, map[string]any{"key": "other_items", "singular": "Other", "plural": "Others", "field_schema": map[string]any{"type": "object"}})
	token := typedObjectAuthFixture(t, handler)
	base := "/api/v1/workspaces/wks_1"
	keyPath := base + "/collections/key_items"
	idPath := base + "/object-types/" + typ.Aggregate.ID + "/objects"
	schema := authRequest(t, handler, http.MethodGet, base+"/schema", token, nil)
	for _, value := range []string{keyPath, idPath, `"method":"PATCH"`, `"method":"DELETE"`, "/{object_id}/transition"} {
		if schema.Code != http.StatusOK || !strings.Contains(schema.Body.String(), value) {
			t.Fatalf("schema missing %q: %d %s", value, schema.Code, schema.Body.String())
		}
	}
	var discovery struct {
		Tables []struct {
			Key    string `json:"key"`
			Routes map[string][]struct {
				Method string `json:"method"`
				Path   string `json:"path"`
			} `json:"object_routes"`
		} `json:"tables"`
	}
	if err := json.Unmarshal(schema.Body.Bytes(), &discovery); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, table := range discovery.Tables {
		if table.Key != "key_items" {
			continue
		}
		found = true
		for kind, path := range map[string]string{"id": idPath, "key": keyPath} {
			want := map[string]bool{"GET " + path: false, "POST " + path: false, "PATCH " + path + "/{object_id}": false, "POST " + path + "/{object_id}/transition": false, "DELETE " + path + "/{object_id}": false}
			for _, route := range table.Routes[kind] {
				entry := route.Method + " " + route.Path
				if _, ok := want[entry]; !ok || want[entry] {
					t.Fatalf("unexpected or duplicate %s route %q", kind, entry)
				}
				want[entry] = true
			}
			for entry, present := range want {
				if !present {
					t.Errorf("missing %s route %q", kind, entry)
				}
			}
		}
	}
	if !found {
		t.Fatal("declared type missing from schema")
	}
	createBody := map[string]any{"title": "Key route", "idempotency_key": "key_create"}
	created := authRequest(t, handler, http.MethodPost, keyPath, token, createBody)
	if created.Code != http.StatusOK {
		t.Fatalf("create: %d %s", created.Code, created.Body.String())
	}
	replay := authRequest(t, handler, http.MethodPost, idPath, token, createBody)
	if replay.Code != http.StatusOK || !strings.Contains(replay.Body.String(), `"outcome":"duplicate"`) {
		t.Fatalf("cross-route replay: %d %s", replay.Code, replay.Body.String())
	}
	var receipt struct {
		Aggregate struct {
			ID string `json:"id"`
		} `json:"aggregate"`
	}
	if err := json.Unmarshal(created.Body.Bytes(), &receipt); err != nil {
		t.Fatal(err)
	}
	row := "/" + receipt.Aggregate.ID
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := testDBExec(db, `INSERT INTO workspaces VALUES('wks_other','other','Other',1,?,?)`, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := testDBExec(db, `INSERT INTO object_types (id,workspace_id,key,singular,plural,schema_version,field_schema_json,relation_schema_json,state_machine_id,version,created_at,updated_at,created_by_principal_id,updated_by_principal_id) SELECT 'other_type','wks_other',key,singular,plural,schema_version,field_schema_json,relation_schema_json,state_machine_id,version,created_at,updated_at,created_by_principal_id,updated_by_principal_id FROM object_types WHERE id=?`, typ.Aggregate.ID); err != nil {
		t.Fatal(err)
	}
	filter := "?filter=" + url.QueryEscape(`(id = "`+receipt.Aggregate.ID+`")`)
	for _, path := range []string{keyPath, idPath} {
		got := authRequest(t, handler, http.MethodGet, path+filter, token, nil)
		if got.Code != http.StatusOK || !strings.Contains(got.Body.String(), receipt.Aggregate.ID) {
			t.Fatalf("list %s: %d %s", path, got.Code, got.Body.String())
		}
	}
	otherList := authRequest(t, handler, http.MethodGet, "/api/v1/workspaces/wks_other/collections/key_items"+filter, token, nil)
	if otherList.Code != http.StatusOK || !strings.Contains(otherList.Body.String(), `"data":[]`) {
		t.Fatalf("other workspace list: %d %s", otherList.Code, otherList.Body.String())
	}
	for _, path := range []string{base + "/collections/other_items" + row, "/api/v1/workspaces/wks_other/collections/key_items" + row} {
		got := authRequest(t, handler, http.MethodPatch, path, token, map[string]any{"title": "Wrong", "idempotency_key": "key_wrong", "expected_version": 1})
		if got.Code != http.StatusNotFound {
			t.Fatalf("mismatch %s: %d %s", path, got.Code, got.Body.String())
		}
	}
	for _, step := range []struct {
		method, path string
		body         map[string]any
		status       int
	}{
		{http.MethodPatch, keyPath + row, map[string]any{"title": "Stale", "idempotency_key": "key_stale", "expected_version": 9}, http.StatusConflict},
		{http.MethodPatch, keyPath + row, map[string]any{"title": "Updated", "idempotency_key": "key_update", "expected_version": 1}, http.StatusOK},
		{http.MethodPost, keyPath + row + "/transition", map[string]any{"to_state": "done", "idempotency_key": "key_move", "expected_version": 2}, http.StatusOK},
		{http.MethodDelete, keyPath + row, map[string]any{"idempotency_key": "key_delete", "expected_version": 3}, http.StatusOK},
	} {
		got := authRequest(t, handler, step.method, step.path, token, step.body)
		if got.Code != step.status {
			t.Fatalf("%s %s: %d %s", step.method, step.path, got.Code, got.Body.String())
		}
	}
	unknown := authRequest(t, handler, http.MethodGet, base+"/collections/missing"+filter, token, nil)
	if unknown.Code != http.StatusNotFound {
		t.Fatalf("unknown: %d %s", unknown.Code, unknown.Body.String())
	}
	if _, err := testDBExec(db, `UPDATE object_types SET archived_at=? WHERE id=?`, time.Now().UTC().Format(time.RFC3339Nano), typ.Aggregate.ID); err != nil {
		t.Fatal(err)
	}
	archived := authRequest(t, handler, http.MethodGet, keyPath+filter, token, nil)
	if archived.Code != http.StatusNotFound {
		t.Fatalf("archived: %d %s", archived.Code, archived.Body.String())
	}
}

func TestObjectKeyRoutesSpecialKeys(t *testing.T) {
	t.Parallel()
	for _, key := range []string{"", ".", "..", "a/b", "~.", "한글"} {
		t.Run(strconv.Quote(key), func(t *testing.T) {
			db, handler, execute := newWorkflowTestRuntime(t)
			typ := execute("special_type", "object_type.define", "object_type", nil, map[string]any{"key": "original", "singular": "Item", "plural": "Items", "field_schema": map[string]any{"type": "object"}})
			if _, err := testDBExec(db, `UPDATE object_types SET key=? WHERE id=?`, key, typ.Aggregate.ID); err != nil {
				t.Fatal(err)
			}
			schema := authRequest(t, handler, http.MethodGet, "/api/v1/workspaces/wks_1/schema", "", nil)
			var discovery struct {
				Tables []struct {
					Key    string                                     `json:"key"`
					Routes map[string][]struct{ Method, Path string } `json:"object_routes"`
				} `json:"tables"`
			}
			if schema.Code != http.StatusOK || json.Unmarshal(schema.Body.Bytes(), &discovery) != nil || len(discovery.Tables) != 1 || discovery.Tables[0].Key != key {
				t.Fatalf("schema: %d %s", schema.Code, schema.Body.String())
			}
			routes := discovery.Tables[0].Routes["key"]
			if key == "" || key == "." || key == ".." {
				if _, exists := discovery.Tables[0].Routes["key"]; exists {
					t.Fatalf("unusable key route advertised: %+v", routes)
				}
				routes = discovery.Tables[0].Routes["id"]
			}
			if len(routes) != 5 || routes[0].Method != http.MethodGet {
				t.Fatalf("key routes: %+v", routes)
			}
			path := routes[0].Path
			got := authRequest(t, handler, http.MethodGet, path+"?filter="+url.QueryEscape("(1 = 0)"), "", nil)
			if got.Code != http.StatusOK || !strings.Contains(got.Body.String(), `"data":[]`) {
				t.Fatalf("GET %q: %d %s", path, got.Code, got.Body.String())
			}
			created := authRequest(t, handler, http.MethodPost, path, "", map[string]any{"title": "Item", "idempotency_key": "special_create"})
			if created.Code != http.StatusOK {
				t.Fatalf("POST %q: %d %s", path, created.Code, created.Body.String())
			}
			var receipt struct {
				Aggregate struct {
					ID string `json:"id"`
				} `json:"aggregate"`
			}
			if err := json.Unmarshal(created.Body.Bytes(), &receipt); err != nil || receipt.Aggregate.ID == "" {
				t.Fatalf("create receipt: %s (%v)", created.Body.String(), err)
			}
			for _, step := range []struct {
				index int
				body  map[string]any
			}{
				{2, map[string]any{"title": "Updated", "idempotency_key": "special_update", "expected_version": 1}},
				{4, map[string]any{"idempotency_key": "special_delete", "expected_version": 2}},
			} {
				route := routes[step.index]
				got := authRequest(t, handler, route.Method, strings.ReplaceAll(route.Path, "{object_id}", receipt.Aggregate.ID), "", step.body)
				if got.Code != http.StatusOK {
					t.Fatalf("%s %q: %d %s", route.Method, route.Path, got.Code, got.Body.String())
				}
			}
		})
	}
}

func TestParseRecordScope(t *testing.T) {
	t.Parallel()
	valid := `(id = "obj_a" || id = "obj_b")`
	ids, err := parseRecordScope(valid)
	if err != nil || len(ids) != 2 || ids[0] != "obj_a" || ids[1] != "obj_b" {
		t.Fatalf("parseRecordScope(%q) = %v, %v", valid, ids, err)
	}
	ids, err = parseRecordScope(`(1 = 0)`)
	if err != nil || len(ids) != 0 {
		t.Fatalf("empty scope = %v, %v", ids, err)
	}
	ids, err = parseRecordScope(`(id = "obj_a" || id = "obj_b") && (id = "obj_b" || id = "obj_c")`)
	if err != nil || len(ids) != 1 || ids[0] != "obj_b" {
		t.Fatalf("composed scope intersection = %v, %v", ids, err)
	}
	ids, err = parseRecordScope(`(1 = 0) && (id = "obj_a")`)
	if err != nil || len(ids) != 0 {
		t.Fatalf("empty composed scope = %v, %v", ids, err)
	}
	ids, err = parseRecordScope(`(id = "a&&b" || id = "c||d")`)
	if err != nil || len(ids) != 2 || ids[0] != "a&&b" || ids[1] != "c||d" {
		t.Fatalf("delimiters inside IDs = %v, %v", ids, err)
	}
	for _, filter := range []string{"", `id = "obj_a"`, `(id = "obj_a" || 1 = 1)`, `(id = "obj_a") && (title = "x")`, `(id = "obj_a") && (id != "obj_b")`, `(id = "")`, `(id = "a") && (id = "b") && (id = "c")`, `(1 = 0) || (id = "obj_a")`} {
		if _, err := parseRecordScope(filter); err == nil {
			t.Errorf("parseRecordScope(%q) accepted unsupported filter", filter)
		}
	}
	tooMany := make([]string, maxRecordScopeIDs+1)
	for i := range tooMany {
		tooMany[i] = `id = "obj_x"`
	}
	if _, err := parseRecordScope("(" + strings.Join(tooMany, " || ") + ")"); err == nil {
		t.Fatal("accepted more IDs than the scope limit")
	}
	if _, err := parseRecordScope("(" + strings.Repeat(" ", maxRecordScopeBytes) + ")"); err == nil {
		t.Fatal("accepted a scope larger than the byte limit")
	}
}

func TestTypedObjectCatalogScopesBeforePagingAndPinsWorkspaceAndType(t *testing.T) {
	t.Parallel()
	db, handler, execute := newWorkflowTestRuntime(t)
	typeReceipt := execute("cmd_scope_type", "object_type.define", "object_type", nil, map[string]any{"key": "scope_items", "singular": "Scope Item", "plural": "Scope Items", "field_schema": map[string]any{"type": "object"}})
	otherType := execute("cmd_scope_other_type", "object_type.define", "object_type", nil, map[string]any{"key": "other_items", "singular": "Other Item", "plural": "Other Items", "field_schema": map[string]any{"type": "object"}})
	first := execute("cmd_scope_first", "object.create", "object_instance", nil, map[string]any{"object_type_key": "scope_items", "title": "Unselected first"})
	allowed := execute("cmd_scope_allowed", "object.create", "object_instance", nil, map[string]any{"object_type_key": "scope_items", "title": "Authorized"})
	token := typedObjectAuthFixture(t, handler)
	if _, err := testDBExec(db, `UPDATE object_instances SET updated_at=? WHERE id=?`, "2999-01-01T00:00:00Z", first.Aggregate.ID); err != nil {
		t.Fatal(err)
	}
	// This is Exposure's exact shape: authorized IDs, ANDed with the caller's id filter.
	composedFilter := `(id = "` + first.Aggregate.ID + `" || id = "` + allowed.Aggregate.ID + `") && (id = "` + allowed.Aggregate.ID + `")`
	path := "/api/v1/workspaces/wks_1/object-types/" + typeReceipt.Aggregate.ID + "/objects?filter=" + url.QueryEscape(composedFilter) + "&limit=1"
	listed := authRequest(t, handler, http.MethodGet, path, token, nil)
	if listed.Code != http.StatusOK || !strings.Contains(listed.Body.String(), `"id":"`+allowed.Aggregate.ID+`"`) || strings.Contains(listed.Body.String(), first.Aggregate.ID) || !strings.Contains(listed.Body.String(), `"next_cursor":null`) {
		t.Fatalf("scoped first page status=%d body=%s", listed.Code, listed.Body.String())
	}
	empty := authRequest(t, handler, http.MethodGet, "/api/v1/workspaces/wks_1/object-types/"+typeReceipt.Aggregate.ID+"/objects?filter="+url.QueryEscape(`(1 = 0) && (id = "`+allowed.Aggregate.ID+`")`), token, nil)
	if empty.Code != http.StatusOK || !strings.Contains(empty.Body.String(), `"data":[]`) {
		t.Fatalf("empty scope status=%d body=%s", empty.Code, empty.Body.String())
	}
	wrongType := authRequest(t, handler, http.MethodGet, "/api/v1/workspaces/wks_1/object-types/"+otherType.Aggregate.ID+"/objects?filter="+url.QueryEscape(`(id = "`+allowed.Aggregate.ID+`")`), token, nil)
	if wrongType.Code != http.StatusOK || !strings.Contains(wrongType.Body.String(), `"data":[]`) {
		t.Fatalf("wrong type status=%d body=%s", wrongType.Code, wrongType.Body.String())
	}
	_, err := testDBExec(db, `INSERT INTO workspaces VALUES('wks_other','other','Other',1,?,?)`, time.Now().UTC().Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano))
	if err != nil {
		t.Fatal(err)
	}

	wrongWorkspace := authRequest(t, handler, http.MethodGet, "/api/v1/workspaces/wks_other/object-types/"+typeReceipt.Aggregate.ID+"/objects?filter="+url.QueryEscape(`(id = "`+allowed.Aggregate.ID+`")`), token, nil)
	if wrongWorkspace.Code != http.StatusOK || !strings.Contains(wrongWorkspace.Body.String(), `"data":[]`) {
		t.Fatalf("wrong workspace status=%d body=%s", wrongWorkspace.Code, wrongWorkspace.Body.String())
	}
	invalid := authRequest(t, handler, http.MethodGet, "/api/v1/workspaces/wks_1/object-types/"+typeReceipt.Aggregate.ID+"/objects?filter="+url.QueryEscape(`(id = "`+allowed.Aggregate.ID+`" || 1 = 1)`), token, nil)
	if invalid.Code != http.StatusBadRequest {
		t.Fatalf("unsupported filter status=%d body=%s", invalid.Code, invalid.Body.String())
	}
	missing := authRequest(t, handler, http.MethodGet, "/api/v1/workspaces/wks_1/object-types/"+typeReceipt.Aggregate.ID+"/objects", token, nil)
	if missing.Code != http.StatusBadRequest {
		t.Fatalf("missing filter status=%d body=%s", missing.Code, missing.Body.String())
	}
}

func TestTypedObjectCommandsPinIdentityAndRequireVersion(t *testing.T) {
	t.Parallel()
	db, handler, execute := newWorkflowTestRuntime(t)
	typeReceipt := execute("cmd_typed_type", "object_type.define", "object_type", nil, map[string]any{"key": "typed_items", "singular": "Typed Item", "plural": "Typed Items", "field_schema": map[string]any{"type": "object"}})
	otherType := execute("cmd_typed_other_type", "object_type.define", "object_type", nil, map[string]any{"key": "typed_other", "singular": "Typed Other", "plural": "Typed Others", "field_schema": map[string]any{"type": "object"}})
	token := typedObjectAuthFixture(t, handler)
	collection := "/api/v1/workspaces/wks_1/object-types/" + typeReceipt.Aggregate.ID + "/objects"
	duplicateCreate := authRequestRaw(t, handler, http.MethodPost, collection, token, `{"title":"First","TITLE":"Second","idempotency_key":"typed_duplicate_title"}`)
	if duplicateCreate.Code != http.StatusBadRequest {
		t.Fatalf("case-colliding create fields status=%d body=%s", duplicateCreate.Code, duplicateCreate.Body.String())
	}
	spoofed := authRequest(t, handler, http.MethodPost, collection, token, map[string]any{"title": "Spoof", "idempotency_key": "typed_spoof", "command_type": "object.delete"})
	if spoofed.Code != http.StatusBadRequest {
		t.Fatalf("spoofed command status=%d body=%s", spoofed.Code, spoofed.Body.String())
	}
	created := authRequest(t, handler, http.MethodPost, collection, token, map[string]any{"title": "Created", "values": map[string]any{}, "idempotency_key": "typed_create"})
	if created.Code != http.StatusOK || !strings.Contains(created.Body.String(), `"outcome":"applied"`) {
		t.Fatalf("create status=%d body=%s", created.Code, created.Body.String())
	}
	var objectID string
	if err := testDBQueryRow(db, `SELECT id FROM object_instances WHERE workspace_id='wks_1' AND title='Created'`).Scan(&objectID); err != nil {
		t.Fatal(err)
	}
	row := "/" + objectID
	for _, body := range []string{
		`{"values":{},"idempotency_key":"typed_duplicate_version","expected_version":1,"EXPECTED_VERSION":2}`,
		`{"values":{},"idempotency_key":"typed_once","IDEMPOTENCY_KEY":"typed_twice","expected_version":1}`,
		`{"values":{"field":1,"field":2},"idempotency_key":"typed_nested_duplicate","expected_version":1}`,
	} {
		duplicate := authRequestRaw(t, handler, http.MethodPatch, collection+row, token, body)
		if duplicate.Code != http.StatusBadRequest {
			t.Errorf("duplicate JSON keys status=%d body=%s for %s", duplicate.Code, duplicate.Body.String(), body)
		}
	}
	wrongType := authRequest(t, handler, http.MethodPatch, "/api/v1/workspaces/wks_1/object-types/"+otherType.Aggregate.ID+"/objects"+row, token, map[string]any{"title": "Wrong type", "idempotency_key": "typed_wrong_type", "expected_version": 1})
	if wrongType.Code != http.StatusNotFound {
		t.Fatalf("wrong type update status=%d body=%s", wrongType.Code, wrongType.Body.String())
	}
	stale := authRequest(t, handler, http.MethodPatch, collection+row, token, map[string]any{"title": "Stale", "idempotency_key": "typed_stale", "expected_version": 9})
	if stale.Code != http.StatusConflict {
		t.Fatalf("stale update status=%d body=%s", stale.Code, stale.Body.String())
	}
	updated := authRequest(t, handler, http.MethodPatch, collection+row, token, map[string]any{"values": map[string]any{"ok": true}, "idempotency_key": "typed_update", "expected_version": 1})
	if updated.Code != http.StatusOK || !strings.Contains(updated.Body.String(), `"version":2`) {
		t.Fatalf("update status=%d body=%s", updated.Code, updated.Body.String())
	}

	archive := authRequest(t, handler, http.MethodDelete, collection+row, token, map[string]any{"idempotency_key": "typed_archive", "expected_version": 2})
	if archive.Code != http.StatusOK {
		t.Fatalf("archive status=%d body=%s", archive.Code, archive.Body.String())
	}
	var archived string
	if err := testDBQueryRow(db, `SELECT archived_at FROM object_instances WHERE id=?`, objectID).Scan(&archived); err != nil || archived == "" {
		t.Fatalf("archive did not change row: archived=%q err=%v", archived, err)
	}
}

func authRequestRaw(t *testing.T, handler http.Handler, method, path, _ string, body string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func TestTypedObjectCommandReplays(t *testing.T) {
	t.Parallel()
	db, handler, execute := newWorkflowTestRuntime(t)
	typ := execute("cmd_replay_type", "object_type.define", "object_type", nil, map[string]any{"key": "replay_items", "singular": "Item", "plural": "Items", "field_schema": map[string]any{"type": "object"}})
	token := typedObjectAuthFixture(t, handler)
	collection := "/api/v1/workspaces/wks_1/object-types/" + typ.Aggregate.ID + "/objects"
	// Capture durable effects as well as the row: a duplicate must append nothing.
	snapshot := func() string {
		t.Helper()
		var rows string
		if err := testDBQueryRow(db, `SELECT COALESCE(json_group_array(json_object('id',id,'title',title,'values',payload_json,'version',version,'archived_at',archived_at,'updated_at',updated_at)),'[]') FROM object_instances`).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		for _, table := range []string{"command_ledger", "activities", "outbox_events", "projection_events", "journal_records"} {
			var count int
			if err := testDBQueryRow(db, `SELECT COUNT(*) FROM ` + table).Scan(&count); err != nil {
				t.Fatal(err)
			}
			rows += fmt.Sprintf("/%s=%d", table, count)
		}
		return rows
	}
	var objectID string
	for _, step := range []struct {
		name, method string
		body         map[string]any
		version      int
	}{
		{"create", http.MethodPost, map[string]any{"title": "Created", "idempotency_key": "replay_create"}, 1},
		{"update", http.MethodPatch, map[string]any{"title": "Updated", "values": map[string]any{"ok": true}, "expected_version": 1, "idempotency_key": "replay_update"}, 2},
		{"archive", http.MethodDelete, map[string]any{"expected_version": 2, "idempotency_key": "replay_archive"}, 3},
	} {
		t.Run(step.name, func(t *testing.T) {
			path := collection
			if objectID != "" {
				path += "/" + objectID
			}
			first := authRequest(t, handler, step.method, path, token, step.body)
			if first.Code != http.StatusOK || !strings.Contains(first.Body.String(), `"outcome":"applied"`) {
				t.Fatalf("first status=%d body=%s", first.Code, first.Body.String())
			}
			var receipt struct {
				CommandID string `json:"command_id"`
				Aggregate struct {
					ID      string `json:"id"`
					Version int    `json:"version"`
				} `json:"aggregate"`
				Projection json.RawMessage `json:"projection"`
			}
			if err := json.Unmarshal(first.Body.Bytes(), &receipt); err != nil {
				t.Fatal(err)
			}
			objectID = receipt.Aggregate.ID
			if receipt.Aggregate.Version != step.version {
				t.Fatalf("version=%d want=%d", receipt.Aggregate.Version, step.version)
			}
			if step.name == "create" {
				var payload string
				if err := testDBQueryRow(db, `SELECT payload_json FROM command_ledger WHERE command_id=?`, receipt.CommandID).Scan(&payload); err != nil {
					t.Fatal(err)
				}
				var fields map[string]json.RawMessage
				if err := json.Unmarshal([]byte(payload), &fields); err != nil {
					t.Fatal(err)
				}
				if _, exists := fields["values"]; exists {
					t.Fatalf("omitted values present in command: %s", payload)
				}
			}
			before := snapshot()
			replay := authRequest(t, handler, step.method, path, token, step.body)
			if replay.Code != http.StatusOK || !strings.Contains(replay.Body.String(), `"outcome":"duplicate"`) {
				t.Fatalf("replay status=%d body=%s", replay.Code, replay.Body.String())
			}
			var duplicate map[string]json.RawMessage
			if err := json.Unmarshal(replay.Body.Bytes(), &duplicate); err != nil {
				t.Fatal(err)
			}
			if string(duplicate["command_id"]) != strconv.Quote(receipt.CommandID) || string(duplicate["projection"]) != string(receipt.Projection) {
				t.Fatalf("replay receipt changed: %s", replay.Body.String())
			}
			if after := snapshot(); after != before {
				t.Fatalf("replay mutated state: before=%s after=%s", before, after)
			}
			changed := make(map[string]any, len(step.body))
			for key, value := range step.body {
				changed[key] = value
			}
			if step.name == "archive" {
				changed["expected_version"] = 3
			} else {
				changed["title"] = "Different"
			}
			conflict := authRequest(t, handler, step.method, path, token, changed)
			if conflict.Code != http.StatusConflict || !strings.Contains(conflict.Body.String(), `"idempotency_conflict"`) {
				t.Fatalf("changed request status=%d body=%s", conflict.Code, conflict.Body.String())
			}
			if after := snapshot(); after != before {
				t.Fatalf("conflict mutated state: before=%s after=%s", before, after)
			}
		})
	}
	before := snapshot()
	fresh := authRequest(t, handler, http.MethodDelete, collection+"/"+objectID, token, map[string]any{"expected_version": 3, "idempotency_key": "new_archive"})
	if fresh.Code != http.StatusConflict {
		t.Fatalf("fresh archive of archived row status=%d body=%s", fresh.Code, fresh.Body.String())
	}

	replay := authRequest(t, handler, http.MethodDelete, collection+"/"+objectID, token, map[string]any{"expected_version": 2, "idempotency_key": "replay_archive"})
	if replay.Code != http.StatusOK || !strings.Contains(replay.Body.String(), `"outcome":"duplicate"`) {
		t.Fatalf("archive replay status=%d body=%s", replay.Code, replay.Body.String())
	}
	if after := snapshot(); after != before {
		t.Fatalf("replay mutated state: before=%s after=%s", before, after)
	}
}

func TestWorkspaceSchemaTransitionAndCausationHeaders(t *testing.T) {
	t.Parallel()
	db, handler, _ := newWorkflowTestRuntime(t)
	token := ""
	wsID := "wks_1"

	defineRes := authRequest(t, handler, http.MethodPost, "/api/v1/kernel/commands", token, map[string]any{
		"command_id":      "cmd_define_task",
		"idempotency_key": "idem_define_task",
		"workspace_id":    wsID,
		"command_type":    "object_type.define",
		"target":          map[string]any{"aggregate_type": "object_type"},
		"preconditions":   []any{},
		"payload": map[string]any{
			"key":      "tasks",
			"singular": "Task",
			"plural":   "Tasks",
			"field_schema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []any{"priority"},
				"state_machine": map[string]any{
					"initial":     "todo",
					"transitions": map[string]any{"todo": []any{"done"}, "done": []any{}},
				},
				"properties": map[string]any{
					"priority": map[string]any{"type": "string", "field_type": "select", "enum": []any{"low", "high"}},
				},
			},
		},
		"causation": map[string]any{"source": "api"},
	})
	if defineRes.Code != http.StatusOK {
		t.Fatalf("define status=%d body=%s", defineRes.Code, defineRes.Body.String())
	}
	var defineOut struct {
		Aggregate struct {
			ID string `json:"id"`
		} `json:"aggregate"`
	}
	if err := json.Unmarshal(defineRes.Body.Bytes(), &defineOut); err != nil {
		t.Fatal(err)
	}
	typeID := defineOut.Aggregate.ID

	evolveRes := authRequest(t, handler, http.MethodPost, "/api/v1/kernel/commands", token, map[string]any{
		"command_id":      "cmd_evolve_task",
		"idempotency_key": "idem_evolve_task",
		"workspace_id":    wsID,
		"command_type":    "object_type.schema_evolve",
		"target":          map[string]any{"aggregate_type": "object_type", "aggregate_id": typeID},
		"preconditions":   []any{map[string]any{"aggregate_type": "object_type", "aggregate_id": typeID, "expected_version": 1}},
		"payload": map[string]any{
			"field_schema": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []any{"priority"},
				"state_machine": map[string]any{
					"initial":     "todo",
					"transitions": map[string]any{"todo": []any{"done"}, "done": []any{}},
				},
				"properties": map[string]any{
					"priority": map[string]any{"type": "string", "field_type": "select", "enum": []any{"low", "high"}},
					"tags":     map[string]any{"type": "array", "field_type": "multi_select", "uniqueItems": true, "items": map[string]any{"type": "string", "enum": []any{"a", "b"}}},
					"due":      map[string]any{"type": "string", "field_type": "date", "format": "date"},
					"link":     map[string]any{"type": "string", "field_type": "url"},
				},
			},
		},
		"causation": map[string]any{"source": "api"},
	})
	if evolveRes.Code != http.StatusOK {
		t.Fatalf("evolve status=%d body=%s", evolveRes.Code, evolveRes.Body.String())
	}

	relRes := authRequest(t, handler, http.MethodPost, "/api/v1/kernel/commands", token, map[string]any{
		"command_id":      "cmd_rel_self",
		"idempotency_key": "idem_rel_self",
		"workspace_id":    wsID,
		"command_type":    "relation_definition.define",
		"target":          map[string]any{"aggregate_type": "relation_definition"},
		"preconditions":   []any{map[string]any{"aggregate_type": "object_type", "aggregate_id": typeID, "expected_version": 2}},
		"payload": map[string]any{
			"key":                 "parent_task",
			"from_object_type_id": typeID,
			"to_object_type_id":   typeID,
			"cardinality":         "many_to_one",
			"required":            false,
		},
		"causation": map[string]any{"source": "api"},
	})
	if relRes.Code != http.StatusOK {
		t.Fatalf("relation status=%d body=%s", relRes.Code, relRes.Body.String())
	}

	schemaRes := authRequest(t, handler, http.MethodGet, "/api/v1/workspaces/"+wsID+"/schema", token, nil)
	if schemaRes.Code != http.StatusOK {
		t.Fatalf("schema status=%d body=%s", schemaRes.Code, schemaRes.Body.String())
	}
	schemaBody := schemaRes.Body.String()
	for _, expected := range []string{`"field_type":"select"`, `"field_type":"multi_select"`, `"field_type":"date"`, `"field_type":"url"`, `"key":"parent_task"`, `"tables":[`, `"columns":[`, `"relations":[`, `"links":[`} {
		if !strings.Contains(schemaBody, expected) {
			t.Fatalf("schema response missing %s: %s", expected, schemaBody)
		}
	}

	revRes := authRequest(t, handler, http.MethodGet, "/api/v1/workspaces/"+wsID+"/object-types/"+typeID+"/schema-revisions", token, nil)
	if revRes.Code != http.StatusOK || !strings.Contains(revRes.Body.String(), `"field_type":"multi_select"`) {
		t.Fatalf("schema-revisions status=%d body=%s", revRes.Code, revRes.Body.String())
	}

	createBody, _ := json.Marshal(map[string]any{
		"title":           "Task 1",
		"values":          map[string]any{"priority": "high", "tags": []any{"a"}, "due": "2026-12-01", "link": "https://example.com"},
		"idempotency_key": "idem_create_task_1",
	})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/workspaces/"+wsID+"/object-types/"+typeID+"/objects", bytes.NewReader(createBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Attempt-ID", "att_123")
	req.Header.Set("X-Causation-Event-ID", "evt_456")
	createRes := httptest.NewRecorder()
	handler.ServeHTTP(createRes, req)
	if createRes.Code != http.StatusOK {
		t.Fatalf("create status=%d body=%s", createRes.Code, createRes.Body.String())
	}
	var createOut struct {
		CommandID string `json:"command_id"`
		Aggregate struct {
			ID string `json:"id"`
		} `json:"aggregate"`
	}
	if err := json.Unmarshal(createRes.Body.Bytes(), &createOut); err != nil {
		t.Fatal(err)
	}

	var causationJSON string
	if err := testDBQueryRow(db, `SELECT causation_json FROM command_ledger WHERE workspace_id=? AND command_id=?`, wsID, createOut.CommandID).Scan(&causationJSON); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(causationJSON, `"attempt_id":"att_123"`) || !strings.Contains(causationJSON, `"event_id":"evt_456"`) {
		t.Fatalf("expected causation headers in ledger: %s", causationJSON)
	}

	transBody, _ := json.Marshal(map[string]any{
		"to_state":         "done",
		"reason":           "completed",
		"expected_version": 1,
		"idempotency_key":  "idem_move_task_1",
	})
	transReq := httptest.NewRequest(http.MethodPost, "/api/v1/workspaces/"+wsID+"/object-types/"+typeID+"/objects/"+createOut.Aggregate.ID+"/transition", bytes.NewReader(transBody))
	transReq.Header.Set("Content-Type", "application/json")
	transReq.Header.Set("X-Attempt-ID", "att_move_1")
	transRes := httptest.NewRecorder()
	handler.ServeHTTP(transRes, transReq)
	if transRes.Code != http.StatusOK || !strings.Contains(transRes.Body.String(), `"outcome":"applied"`) {
		t.Fatalf("transition status=%d body=%s", transRes.Code, transRes.Body.String())
	}
	readRes := authRequest(t, handler, http.MethodGet, "/api/v1/workspaces/"+wsID+"/objects/"+createOut.Aggregate.ID, token, nil)
	if readRes.Code != http.StatusOK || !strings.Contains(readRes.Body.String(), `"state_key":"done"`) {
		t.Fatalf("read after transition status=%d body=%s", readRes.Code, readRes.Body.String())
	}
}
