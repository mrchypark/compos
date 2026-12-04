package kernel

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/mrchypark/compos/internal/store"
)

func TestRequiredPreconditionsMatchTarget(t *testing.T) {
	for _, d := range definitions {
		for _, required := range d.RequiredPreconditions {
			if d.TargetAggregateID != "required" || required != d.AllowedTargetAggregateTypes[0] {
				continue
			}
			t.Run(d.WireName, func(t *testing.T) {
				id := "target"
				c := Command{CommandType: d.WireName, Target: Target{AggregateType: required, AggregateID: &id}}
				for _, kind := range d.RequiredPreconditions {
					c.Preconditions = append(c.Preconditions, Precondition{AggregateType: kind, AggregateID: "other"})
				}
				if err := checkRequiredPreconditions(c); err == nil {
					t.Fatal("accepted a different target")
				}
				c.Preconditions = append(c.Preconditions, Precondition{AggregateType: required, AggregateID: id})
				if err := checkRequiredPreconditions(c); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestObjectUpdateRequiresTargetPrecondition(t *testing.T) {
	for _, backend := range []string{"sqlite", "rhiza"} {
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			var s *store.Store
			if backend == "rhiza" {
				s = openRhizaKernelStore(t, ctx, "target-precondition")
			} else {
				var err error
				s, err = store.Open(ctx, store.Options{Path: filepath.Join(t.TempDir(), "test.sqlite")})
				if err != nil {
					t.Fatal(err)
				}
				if _, err = s.DB().Exec(`INSERT INTO workspaces VALUES('wks_1','one','One',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`); err != nil {
					t.Fatal(err)
				}
			}
			defer s.Close()
			e := testStoreExecutor(s)
			execute(t, e, "dev", command("type", "type", "object_type.define", "object_type", nil, map[string]any{"key": "notes", "singular": "Note", "plural": "Notes", "field_schema": map[string]any{"type": "object"}}))
			a := execute(t, e, "dev", command("a", "a", "object.create", "object_instance", nil, map[string]any{"object_type_key": "notes", "title": "A"})).Aggregate.ID
			b := execute(t, e, "dev", command("b", "b", "object.create", "object_instance", nil, map[string]any{"object_type_key": "notes", "title": "B"})).Aggregate.ID
			update := command("update", "update", "object.update", "object_instance", &a, map[string]any{"title": "Changed"})
			update.Preconditions = []Precondition{{AggregateType: "object_instance", AggregateID: b, ExpectedVersion: 1}}
			assertCommandOutcome(t, e, update, "precondition_failed")
			var title string
			var version int64
			if err := s.ReadRow(ctx, store.ReadLinearizable, `SELECT title,version FROM object_instances WHERE id=?`, a).Scan(&title, &version); err != nil || title != "A" || version != 1 {
				t.Fatalf("title=%q version=%d err=%v", title, version, err)
			}
			update.Preconditions = append(update.Preconditions, Precondition{AggregateType: "object_instance", AggregateID: a, ExpectedVersion: 1})
			execute(t, e, "dev", update)
			stale := command("stale", "stale", "object.update", "object_instance", &a, map[string]any{"title": "Stale"})
			stale.Preconditions = update.Preconditions
			assertCommandOutcome(t, e, stale, "precondition_failed")
		})
	}
}
