package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/mrchypark/compos/internal/store"
)

func TestWorkspaceIDHTTP(t *testing.T) {
	db, err := store.OpenLocalRhiza(context.Background(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	h := newTestServer(db)
	defer h.Close()
	const create = "/api/v1/workspaces"
	const resolve = "/api/v1/workspace-creation-result"
	intent := func(key string, id any) map[string]any {
		return map[string]any{"name": key, "key": key, "idempotency_key": "create-" + key, "workspace_id": id}
	}
	type workspace struct {
		ID          string
		WorkspaceID string `json:"workspace_id"`
	}
	type response struct {
		Data   workspace
		Status string
		Result struct{ Data workspace }
		Error  struct{ Code string }
	}
	check := func(t *testing.T, w *httptest.ResponseRecorder, status int) response {
		t.Helper()
		var r response
		if w.Code != status || json.Unmarshal(w.Body.Bytes(), &r) != nil {
			t.Fatalf("want %d, got %d: %s", status, w.Code, w.Body)
		}
		return r
	}
	result := func(t *testing.T, body map[string]any, status, id string) {
		t.Helper()
		r := check(t, request(t, h, "POST", resolve, body), 200)
		if r.Status != status || r.Result.Data != (workspace{id, id}) {
			t.Fatalf("want %s id=%q, got %+v", status, id, r)
		}
	}
	t.Run("explicit", func(t *testing.T) {
		const id = "Team_9.A-b"
		body := intent("team", id)
		result(t, body, "unknown", "")
		for _, status := range []int{201, 200} {
			r := check(t, request(t, h, "POST", create, body), status)
			if r.Data != (workspace{id, id}) {
				t.Fatalf("wrong workspace: %+v", r)
			}
		}
		result(t, body, "committed", id)
		lower := strings.ToLower(id)
		changed := intent("team", lower)
		result(t, changed, "conflict", "")
		check(t, request(t, h, "POST", create, changed), 409)
		delete(changed, "workspace_id")
		result(t, changed, "conflict", "")
		r := check(t, request(t, h, "POST", create, intent("lower", lower)), 201)
		if r.Data != (workspace{lower, lower}) {
			t.Fatalf("case lost: %+v", r)
		}
		event := map[string]any{"adapter_id": "feed", "inbound_event_id": "one", "payload": map[string]any{"value": 1}}
		for _, pathID := range []string{id, lower} {
			check(t, request(t, h, "POST", create+"/"+pathID+"/adapter/inbound-events", event), 202)
		}
	})
	t.Run("omitted", func(t *testing.T) {
		body := intent("legacy", nil)
		delete(body, "workspace_id")
		r := check(t, request(t, h, "POST", create, body), 201)
		id := r.Data.ID
		if !strings.HasPrefix(id, "wks_") || uuid.Validate(strings.TrimPrefix(id, "wks_")) != nil || r.Data.WorkspaceID != id {
			t.Fatalf("legacy ID: %+v", r)
		}
		result(t, body, "committed", id)
		if check(t, request(t, h, "POST", create, body), 200).Data != r.Data {
			t.Fatal("legacy replay changed ID")
		}
		result(t, intent("legacy", id), "conflict", "")
	})
	t.Run("boundaries", func(t *testing.T) {
		for i, id := range []string{"-", "_", "0", strings.Repeat("A", 128)} {
			body := intent(fmt.Sprintf("valid-%d", i), id)
			if check(t, request(t, h, "POST", create, body), 201).Data != (workspace{id, id}) {
				t.Errorf("ID not preserved: %q", id)
			}
		}
	})
	t.Run("duplicate fields", func(t *testing.T) {
		for _, fields := range []string{
			`"workspace_id":"A","workspace_id":"A"`,
			`"workspace_id":"A","workspace_id":"B"`,
			`"workspace_id":"A","WORKSPACE_ID":"B"`,
			`"WORKSPACE_ID":"A","workspace_id":"B"`,
		} {
			body := `{"name":"Duplicate","idempotency_key":"duplicate",` + fields + `}`
			for _, path := range []string{create, resolve} {
				req := httptest.NewRequest("POST", path, strings.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)
				if w.Code != 400 {
					t.Errorf("%s with %s: want 400, got %d: %s", path, fields, w.Code, w.Body)
				}
			}
		}
	})
	t.Run("malformed", func(t *testing.T) {
		for i, id := range []any{nil, "", false, 42, []string{"a"}, map[string]string{}, ".", "..", ".hidden", " a", "a ", "a/b", "a%2Fb", "a?b", "a#b", "a+b", "a\nb", "한글", strings.Repeat("a", 129)} {
			body := intent(fmt.Sprintf("invalid-%d", i), id)
			for _, path := range []string{resolve, create} {
				if w := request(t, h, "POST", path, body); w.Code != 400 {
					t.Errorf("%s workspace_id=%#v: got %d, want 400", path, id, w.Code)
				}
			}
		}
	})
	t.Run("collision", func(t *testing.T) {
		first := intent("owner", "Reserved")
		other := intent("other", "Reserved")
		check(t, request(t, h, "POST", create, first), 201)
		r := check(t, request(t, h, "POST", create, other), 409)
		if r.Error.Code != "workspace_id_conflict" {
			t.Fatalf("wrong conflict: %+v", r)
		}
		result(t, first, "committed", "Reserved")
		result(t, other, "unknown", "")
	})
	t.Run("concurrent", func(t *testing.T) {
		const n = 6
		start := make(chan struct{})
		var wg sync.WaitGroup
		var replies [n]*httptest.ResponseRecorder
		for i := range replies {
			wg.Go(func() {
				<-start
				replies[i] = request(t, h, "POST", create, intent(fmt.Sprintf("race-%d", i), "Contended"))
			})
		}
		close(start)
		wg.Wait()
		winners := 0
		for i, w := range replies {
			body := intent(fmt.Sprintf("race-%d", i), "Contended")
			if w.Code == 201 {
				winners++
				result(t, body, "committed", "Contended")
			} else {
				if check(t, w, 409).Error.Code != "workspace_id_conflict" {
					t.Fatalf("unexpected conflict: %s", w.Body)
				}
				result(t, body, "unknown", "")
			}
		}
		if winners != 1 {
			t.Fatalf("got %d winners, want 1", winners)
		}
	})
}
