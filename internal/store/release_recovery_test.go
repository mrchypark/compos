package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

// Only a store created in Local mode can use this single-node DR procedure.
func TestReleaseSingleNodeArchiveRecovery(t *testing.T) {
	for _, provider := range releaseProviders() {
		t.Run(provider, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			config := rhiza.Config{
				ClusterID: "release-recovery", NodeID: "node-1", Local: true,
				DataDir:            filepath.Join(t.TempDir(), "data"),
				ObjStoreDurability: rhiza.ObjectStoreDurabilityBeforeAck,
			}
			configureReleaseProvider(t, ctx, provider, &config)
			original, err := OpenRhiza(ctx, config)
			if err != nil {
				t.Fatal(err)
			}
			if err := original.Exec(ctx, "release-recovery-write", `INSERT INTO workspaces(id,key,name,version,created_at,updated_at) VALUES('recovered','recovered','Recovered',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`); err != nil {
				_ = original.Close()
				t.Fatal(err)
			}
			if err := original.Close(); err != nil {
				t.Fatal(err)
			}
			// Set aside the entire closed root, preserving the archive and binding.
			if err := os.Rename(config.DataDir, config.DataDir+".offline"); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Lstat(config.DataDir); !os.IsNotExist(err) {
				t.Fatalf("expected absent data root before recovery, got %v", err)
			}
			recovered, err := OpenRhiza(ctx, config)
			if err != nil {
				t.Fatalf("restore Local archive with absent data root: %v", err)
			}
			defer recovered.Close()
			var name string
			if err := recovered.ReadRow(ctx, ReadLinearizable, `SELECT name FROM workspaces WHERE id='recovered'`).Scan(&name); err != nil || name != "Recovered" {
				t.Fatalf("recovered name=%q err=%v", name, err)
			}
		})
	}
}
