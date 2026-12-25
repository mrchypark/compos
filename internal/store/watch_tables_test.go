package store

import (
	"context"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

func TestStoreWatchTables(t *testing.T) {
	ctx := context.Background()
	s, err := OpenLocalRhiza(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ch, stop, ok := s.WatchTables("workspaces")
	if !ok || ch == nil {
		t.Fatalf("expected WatchTables to be active on local Rhiza store, got ok=%v ch=%v", ok, ch)
	}
	defer stop()

	// Unrelated table write should not trigger the workspaces watch.
	if err := s.ApplyStatements(ctx, "watch-unrelated", []rhiza.SQLStatement{{
		SQL:  `UPDATE schema_metadata SET applied_at = ? WHERE id = 1`,
		Args: []any{"2026-01-01T00:00:00Z"},
	}}); err != nil {
		t.Fatal(err)
	}
	select {
	case tip := <-ch:
		t.Fatalf("unexpected watch wakeup at tip %d for unrelated table write", tip)
	case <-time.After(100 * time.Millisecond):
	}

	// Watched table write should wake the channel promptly.
	if err := s.ApplyStatements(ctx, "watch-workspaces", []rhiza.SQLStatement{{
		SQL:  `INSERT INTO workspaces(id, key, name, version, created_at, updated_at) VALUES (?, ?, ?, 1, ?, ?)`,
		Args: []any{"ws_watch_1", "watch", "Watch Test", "2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z"},
	}}); err != nil {
		t.Fatal(err)
	}
	select {
	case tip, open := <-ch:
		if !open || tip == 0 {
			t.Fatalf("expected non-zero tip wakeup, got tip=%d open=%v", tip, open)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for WatchTables wakeup on watched table")
	}
}

func TestStoreWatchTablesFallbackWithoutWatcher(t *testing.T) {
	s := &Store{kind: "rhiza", runtime: nil}
	ch, stop, ok := s.WatchTables("outbox_events")
	if ok || ch != nil {
		t.Fatalf("expected fallback (nil, false), got ch=%v ok=%v", ch, ok)
	}
	stop()
}
