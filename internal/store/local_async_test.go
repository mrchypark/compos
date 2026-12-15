package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

// Async ACK establishes local visibility, not an archive recovery point.
// Restart with the original root; never substitute this for the before-ack gate.
func TestRhizaLocalAsyncRestart(t *testing.T) {
	for _, provider := range releaseProviders() {
		t.Run(provider, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			cfg := rhiza.Config{
				ClusterID: "local-async", NodeID: "node-1", Local: true,
				DataDir:            filepath.Join(t.TempDir(), "data"),
				ObjStoreDurability: "async",
			}
			configureReleaseProvider(t, ctx, provider, &cfg)
			for _, phase := range []string{"initial", "restart"} {
				db, err := OpenRhiza(ctx, cfg)
				if err != nil {
					t.Fatalf("%s open: %v", phase, err)
				}
				if phase == "initial" {
					err = db.Exec(ctx, "async-write", `INSERT INTO workspaces(id,key,name,version,created_at,updated_at)
						VALUES('async','async','Local async',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`)
				}
				var name string
				if err == nil {
					err = db.ReadRow(ctx, ReadLinearizable, `SELECT name FROM workspaces WHERE id='async'`).Scan(&name)
				}
				if closeErr := db.Close(); closeErr != nil {
					t.Errorf("%s close: %v", phase, closeErr)
				}
				if err != nil || name != "Local async" || t.Failed() {
					t.Fatalf("%s name=%q err=%v", phase, name, err)
				}
			}
		})
	}
}
