package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

// This checks replay after graceful close, not abrupt process or host failure.
func TestReleaseSingleNodeReplay(t *testing.T) {
	for _, provider := range releaseProviders() {
		t.Run(provider, func(t *testing.T) { testArchiveRecoveryRetainsRequestReplay(t, provider) })
	}
}

func testArchiveRecoveryRetainsRequestReplay(t *testing.T, provider string) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	config := rhiza.Config{
		ClusterID: "release-replay", NodeID: "node-1", DataDir: filepath.Join(t.TempDir(), "data"),
		Local: true, ObjStoreDurability: rhiza.ObjectStoreDurabilityBeforeAck,
	}
	configureReleaseProvider(t, ctx, provider, &config)
	original, err := OpenRhiza(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	const query = `INSERT INTO workspaces(id,key,name,version,created_at,updated_at) VALUES(?,?,?,1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`
	if err := original.Exec(ctx, "replay-write", query, "replay", "replay", "Original"); err != nil {
		_ = original.Close()
		t.Fatal(err)
	}
	if err := original.Close(); err != nil {
		t.Fatal(err)
	}
	setAsideStoppedLocalRoot(t, config.DataDir)
	recovered, err := OpenRhiza(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	var id, key, name string
	if err := recovered.ReadRow(ctx, ReadLinearizable, `SELECT id, key, name FROM workspaces WHERE id = ?`, "replay").Scan(&id, &key, &name); err != nil || id != "replay" || key != "replay" || name != "Original" {
		t.Fatalf("recovered workspace: id=%q key=%q name=%q err=%v", id, key, name, err)
	}
	if err := recovered.Exec(ctx, "replay-write", query, "different", "different", "Different"); !errors.Is(err, rhiza.ErrRequestConflict) {
		t.Fatalf("changed request must conflict, got %v", err)
	}
	if err := recovered.Exec(ctx, "replay-write", query, "replay", "replay", "Original"); err != nil {
		t.Fatalf("replay after recovery: %v", err)
	}
	var count int
	if err := recovered.ReadRow(ctx, ReadLinearizable, `SELECT COUNT(*) FROM workspaces`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("workspace count=%d err=%v", count, err)
	}
}

// Call only after Close or Wait. Restore at the same path without any
// surviving local files, keeping the original writer's root intact.
func setAsideStoppedLocalRoot(t *testing.T, root string) {
	t.Helper()
	if err := os.Rename(root, root+".offline"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatalf("expected absent data root before recovery, got %v", err)
	}
}
