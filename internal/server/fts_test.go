package server

import (
	"encoding/json"
	"net/http"
	"net/url"
	"testing"
)

func TestParseRecordScopeEmptyMatchForms(t *testing.T) {
	t.Parallel()
	for _, filter := range []string{
		`(1 = 0)`, `(1=0)`, `1 = 0`, `1=0`,
		`(1 == 0)`, `1 == 0`, `(0 = 1)`, `0 = 1`, `(0 == 1)`,
		`false`, `(false)`, `FALSE`, `(FALSE)`,
		`1 = 0 && (id = "obj_a")`, `(id = "obj_a") && 1 = 0`,
		`false && (id = "obj_a")`, `(id = "obj_a") && false`,
		`1=0 && (1=0)`,
	} {
		ids, err := parseRecordScope(filter)
		if err != nil || len(ids) != 0 {
			t.Errorf("parseRecordScope(%q) = %v, %v; want empty slice and nil error", filter, ids, err)
		}
	}
	for _, invalid := range []string{
		`1 = 0 || (id = "obj_a")`,
		`false || (id = "obj_a")`,
		`true`, `(true)`, `1 = 1`, `(1 = 1)`,
		`1 = 0 && (title = "x")`,
	} {
		if _, err := parseRecordScope(invalid); err == nil {
			t.Errorf("parseRecordScope(%q) accepted invalid filter", invalid)
		}
	}
}

func TestTypedObjectListEmptyMatchFilterReturns200Empty(t *testing.T) {
	t.Parallel()
	_, handler, execute := newWorkflowTestRuntime(t)
	typeReceipt := execute("cmd_empty_type", "object_type.define", "object_type", nil, map[string]any{
		"key": "tickets", "singular": "Ticket", "plural": "Tickets",
		"field_schema": map[string]any{"type": "object"},
	})
	execute("cmd_empty_obj", "object.create", "object_instance", nil, map[string]any{
		"object_type_key": "tickets", "title": "Hidden Ticket",
	})
	token := typedObjectAuthFixture(t, handler)
	for _, filter := range []string{`1 = 0`, `1=0`, `(1=0)`, `false`, `(false)`, `1 == 0`, `(id = "obj_x") && false`} {
		path := "/api/v1/workspaces/wks_1/object-types/" + typeReceipt.Aggregate.ID + "/objects?filter=" + url.QueryEscape(filter)
		res := authRequest(t, handler, http.MethodGet, path, token, nil)
		if res.Code != http.StatusOK {
			t.Fatalf("filter=%q status=%d body=%s", filter, res.Code, res.Body.String())
		}
		var body struct {
			Data        []any          `json:"data"`
			Page        map[string]any `json:"page"`
			Consistency map[string]any `json:"consistency"`
		}
		if err := json.Unmarshal(res.Body.Bytes(), &body); err != nil {
			t.Fatalf("filter=%q decode: %v", filter, err)
		}
		if len(body.Data) != 0 || body.Page == nil || body.Consistency == nil {
			t.Fatalf("filter=%q unexpected body: %s", filter, res.Body.String())
		}
	}
}

func TestRecordFTS5SearchAcrossObjectsAndTypedScope(t *testing.T) {
	t.Parallel()
	_, handler, execute := newWorkflowTestRuntime(t)
	ordersType := execute("cmd_fts_orders_type", "object_type.define", "object_type", nil, map[string]any{
		"key": "orders", "singular": "Order", "plural": "Orders",
		"field_schema": map[string]any{
			"type": "object",
			"properties": map[string]any{
				"customer": map[string]any{"type": "string"},
				"note":     map[string]any{"type": "string"},
			},
		},
	})
	execute("cmd_fts_notes_type", "object_type.define", "object_type", nil, map[string]any{
		"key": "notes", "singular": "Note", "plural": "Notes",
		"field_schema": map[string]any{"type": "object", "properties": map[string]any{"body": map[string]any{"type": "string"}}},
	})

	ord1 := execute("cmd_fts_ord1", "object.create", "object_instance", nil, map[string]any{
		"object_type_key": "orders", "title": "Acme Enterprise Renewal",
		"values": map[string]any{"customer": "Acme Corp", "note": "긴급 결제 확인 필요"},
	})
	ord2 := execute("cmd_fts_ord2", "object.create", "object_instance", nil, map[string]any{
		"object_type_key": "orders", "title": "Beta Starter Plan",
		"values": map[string]any{"customer": "Beta LLC", "note": "annual renewal"},
	})
	execute("cmd_fts_note1", "object.create", "object_instance", nil, map[string]any{
		"object_type_key": "notes", "title": "Acme Meeting Memo",
		"values": map[string]any{"body": "Discussed renewal timeline"},
	})

	// 1. Workspace-wide FTS5 search matches title + body across types.
	res := request(t, handler, http.MethodGet, "/api/v1/workspaces/wks_1/objects?q="+url.QueryEscape("renewal"), nil)
	if res.Code != http.StatusOK {
		t.Fatalf("workspace search status=%d body=%s", res.Code, res.Body.String())
	}
	var list struct {
		Data []struct {
			ID    string `json:"id"`
			Title string `json:"title"`
		} `json:"data"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Data) != 3 {
		t.Fatalf("expected 3 renewal hits, got %d (%s)", len(list.Data), res.Body.String())
	}

	// 2. Korean term + object_type filter matches nested field values.
	res = request(t, handler, http.MethodGet, "/api/v1/workspaces/wks_1/objects?object_type=orders&q="+url.QueryEscape("결제"), nil)
	if res.Code != http.StatusOK {
		t.Fatalf("korean search status=%d body=%s", res.Code, res.Body.String())
	}
	list.Data = nil
	if err := json.Unmarshal(res.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Data) != 1 || list.Data[0].ID != ord1.Aggregate.ID {
		t.Fatalf("expected only ord1 for Korean query, got %+v", list.Data)
	}

	// 3. Typed object list enforces recordScope alongside FTS5 ?q=.
	token := typedObjectAuthFixture(t, handler)
	scope := `(id = "` + ord2.Aggregate.ID + `")`
	typedPath := "/api/v1/workspaces/wks_1/object-types/" + ordersType.Aggregate.ID + "/objects?filter=" + url.QueryEscape(scope) + "&q=" + url.QueryEscape("renewal")
	res = authRequest(t, handler, http.MethodGet, typedPath, token, nil)
	if res.Code != http.StatusOK {
		t.Fatalf("typed fts search status=%d body=%s", res.Code, res.Body.String())
	}
	list.Data = nil
	if err := json.Unmarshal(res.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Data) != 1 || list.Data[0].ID != ord2.Aggregate.ID {
		t.Fatalf("expected scoped ord2 only, got %+v", list.Data)
	}

	// 4. Special characters / FTS5 operators never cause 500 or syntax errors.
	res = request(t, handler, http.MethodGet, "/api/v1/workspaces/wks_1/objects?q="+url.QueryEscape(`"acme-corp" OR NOT (foo:bar)*`), nil)
	if res.Code != http.StatusOK {
		t.Fatalf("special-char query status=%d body=%s", res.Code, res.Body.String())
	}

	// 5. Archiving an object immediately removes it from subsequent FTS5 searches.
	delPath := "/api/v1/workspaces/wks_1/object-types/" + ordersType.Aggregate.ID + "/objects/" + ord1.Aggregate.ID
	delRes := authRequest(t, handler, http.MethodDelete, delPath, token, map[string]any{"idempotency_key": "cmd_fts_del1", "expected_version": 1})
	if delRes.Code != http.StatusOK {
		t.Fatalf("archive ord1 status=%d body=%s", delRes.Code, delRes.Body.String())
	}
	res = request(t, handler, http.MethodGet, "/api/v1/workspaces/wks_1/objects?object_type=orders&q="+url.QueryEscape("결제"), nil)
	if res.Code != http.StatusOK {
		t.Fatalf("post-delete search status=%d body=%s", res.Code, res.Body.String())
	}
	list.Data = nil
	if err := json.Unmarshal(res.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Data) != 0 {
		t.Fatalf("archived object still appeared in FTS5 search: %+v", list.Data)
	}
}
