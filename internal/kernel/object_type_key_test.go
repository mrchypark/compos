package kernel

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/mrchypark/compos/internal/store"
)

func TestObjectTypeKeyValidation(t *testing.T) {
	for _, backend := range []string{"sqlite", "rhiza"} {
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			var s *store.Store
			if backend == "rhiza" {
				s = openRhizaKernelStore(t, ctx, "object-type-keys")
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
			for i, key := range []string{"", ".", "..", "...", "a/b", "한글"} {
				id := fmt.Sprintf("key_%d", i)
				c := command(id, id, "object_type.define", "object_type", nil, map[string]any{"key": key, "singular": "Item", "plural": "Items", "field_schema": map[string]any{"type": "object"}})
				if i < 3 {
					assertCommandOutcome(t, e, c, "schema_mismatch")
				} else if _, err := e.Execute(ctx, "dev", c); err != nil {
					t.Fatalf("key %q: %v", key, err)
				}
			}
			var count int
			if err := s.ReadRow(ctx, store.ReadLinearizable, `SELECT COUNT(*) FROM object_types WHERE key IN ('','.','..')`).Scan(&count); err != nil || count != 0 {
				t.Fatalf("invalid object types: count=%d err=%v", count, err)
			}
		})
	}
}
