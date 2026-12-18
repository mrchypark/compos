package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/compos/internal/store"
)

func clearStorageEnv(t *testing.T) {
	t.Helper()
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "RHIZA_") || strings.HasPrefix(key, "COMPOS_RHIZA_") || key == managedApproval {
			t.Setenv(key, "")
			if err := os.Unsetenv(key); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Restore any default installed by storageConfig at test cleanup.
	t.Setenv("RHIZA_OBJSTORE_DURABILITY", "")
	if err := os.Unsetenv("RHIZA_OBJSTORE_DURABILITY"); err != nil {
		t.Fatal(err)
	}
}

func nativeDirect(t *testing.T, root string) {
	t.Helper()
	clearStorageEnv(t)
	t.Setenv("RHIZA_APP_MODE", "direct")
	t.Setenv("RHIZA_CLUSTER_ID", "native-test")
	t.Setenv("RHIZA_NODE_ID", "n1")
	t.Setenv("RHIZA_DATA_DIR", root)
	t.Setenv("RHIZA_OBJSTORE_PROVIDER", "filesystem")
	t.Setenv("RHIZA_OBJSTORE_DIR", t.TempDir())
}

func TestStorageSelection(t *testing.T) {
	clearStorageEnv(t)
	for _, explicit := range []bool{false, true} {
		if c, m, err := storageConfig(explicit); err != nil || m || c != nil {
			t.Fatalf("SQLite: %v", err)
		}
	}
	t.Setenv("RHIZA_CLUSTER_UID", "uid")
	t.Setenv("RHIZA_CLUSTER_NAME", "compos")
	t.Setenv(managedApproval, "true")
	for _, mode := range []string{"auto", "managed"} {
		if mode == "managed" {
			t.Setenv("RHIZA_APP_MODE", mode)
		}
		if c, m, err := storageConfig(false); err != nil || !m || c != nil {
			t.Fatalf("%s: %v", mode, err)
		}
		if _, _, err := storageConfig(true); err == nil {
			t.Fatal("accepted SQLite")
		}
	}
	for _, setting := range []string{
		"RHIZA_LOCAL=true",
		"RHIZA_PVC_CONFIG=file",
		"RHIZA_OBJSTORE_DURABILITY=async",
		"RHIZA_MEMBERS=[]",
		"RHIZA_CLUSTER_MEMBERS=[]",
		"RHIZA_DATA_DIR=data",
		"RHIZA_PEER_TOKEN=token",
		"RHIZA_PEER_TOKENS={}",
		"RHIZA_PEER_UNKNOWN=x",
		"RHIZA_PEER_ADDR=addr",
		"RHIZA_CLUSTER_ID=id",
		"RHIZA_NODE_ID=node",
		"RHIZA_APP_MODE=direct",
		"RHIZA_APP_MODE=",
		"RHIZA_CLUSTER_UID= ",
		managedApproval + "=false",
		managedApproval + "=TRUE",
		"COMPOS_RHIZA_MANAGED=true",
	} {
		t.Run(setting, func(t *testing.T) {
			key, value, _ := strings.Cut(setting, "=")
			t.Setenv(key, value)
			if _, _, err := storageConfig(false); err == nil {
				t.Errorf("accepted %s", setting)
			}
		})
	}
}

func TestNativeDirectRejectsMixedSettings(t *testing.T) {
	nativeDirect(t, t.TempDir())
	if _, _, err := storageConfig(true); err == nil {
		t.Fatal("accepted SQLite")
	}
	for _, setting := range []string{
		"RHIZA_MEMBERS=[]",
		"COMPOS_RHIZA_LOCAL=true",
		"COMPOS_RHIZA_PEER_TOKENS=",
		managedApproval + "=true",
		"RHIZA_CLUSTER_UID=uid",
		"RHIZA_CLUSTER_NAME=compos",
		"RHIZA_OBJSTORE_DURABILITY=",
		"RHIZA_DATA_DIR=",
		"RHIZA_PVC_CONFIG=",
	} {
		t.Run(setting, func(t *testing.T) {
			key, value, _ := strings.Cut(setting, "=")
			t.Setenv(key, value)
			if _, _, err := storageConfig(false); err == nil {
				t.Errorf("accepted %s", setting)
			}
		})
	}
}

func TestNativeDirectLocal(t *testing.T) {
	for _, d := range []string{"default", "async", "before-ack"} {
		t.Run(d, func(t *testing.T) {
			nativeDirect(t, filepath.Join(t.TempDir(), "node"))
			t.Setenv("RHIZA_LOCAL", "true")
			want := d
			if d == "default" {
				want = "async"
			} else {
				t.Setenv("RHIZA_OBJSTORE_DURABILITY", d)
			}
			c, m, err := storageConfig(false)
			if err != nil || m || c == nil || !c.Local || string(c.ObjStoreDurability) != want {
				t.Fatalf("expected Local %s: %v", want, err)
			}
			db, err := store.OpenDirectRhizaApp(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestLocalConfigArchiveRestore(t *testing.T) {
	root := filepath.Join(t.TempDir(), "node")
	nativeDirect(t, root)
	t.Setenv("RHIZA_LOCAL", "true")
	t.Setenv("RHIZA_OBJSTORE_DURABILITY", "before-ack")
	ctx := t.Context()
	db, e := store.OpenDirectRhizaApp(ctx)
	if e != nil {
		t.Fatal(e)
	}
	writeErr := db.Exec(ctx, "local-config-test", `INSERT INTO workspaces(id,key,name,version,created_at,updated_at) VALUES('local','local','Local',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`)
	if e := db.Close(); e != nil {
		t.Fatal(e)
	}
	if writeErr != nil {
		t.Fatal(writeErr)
	}
	if e := os.Rename(root, root+".offline"); e != nil {
		t.Fatal(e)
	}
	restored, e := store.OpenDirectRhizaApp(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer func() {
		if err := restored.Close(); err != nil {
			t.Error(err)
		}
	}()
	var name string
	if e := restored.ReadRow(ctx, store.ReadLinearizable, "SELECT name FROM workspaces WHERE id='local'").Scan(&name); e != nil || name != "Local" {
		t.Fatal(name, e)
	}
}

func TestLocalDoesNotConvertExistingVoter(t *testing.T) {
	root := filepath.Join(t.TempDir(), "node")
	nativeDirect(t, root)
	db, err := store.OpenDirectRhizaApp(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RHIZA_LOCAL", "true")
	if converted, err := store.OpenDirectRhizaApp(t.Context()); err == nil {
		converted.Close()
		t.Fatal("unexpected conversion to Local")
	}
	t.Setenv("RHIZA_LOCAL", "false")
	reopened, err := store.OpenDirectRhizaApp(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestNativeMembership(t *testing.T) {
	nativeDirect(t, t.TempDir())
	t.Setenv("RHIZA_CLUSTER_MEMBERS", `[{"node_id":"n1","peer_url":"quic://a:9000"},{"node_id":"n2","peer_url":"quic://b:9000"},{"node_id":"n3","peer_url":"quic://c:9000"}]`)
	c, m, err := storageConfig(false)
	if err != nil || m || c == nil || len(c.Members) != 3 || c.ObjStoreDurability != "async" {
		t.Fatalf("expected direct HA with async: %v", err)
	}
}

func TestNativePVCConflicts(t *testing.T) {
	clearStorageEnv(t)
	t.Setenv("RHIZA_APP_MODE", "direct")
	t.Setenv("RHIZA_PVC_CONFIG", " ")
	if _, _, err := storageConfig(false); err == nil || !strings.Contains(err.Error(), "empty RHIZA_PVC_CONFIG") {
		t.Fatalf("empty PVC: %v", err)
	}
	t.Setenv("RHIZA_PVC_CONFIG", "not-read.json")
	for _, key := range []string{"RHIZA_DATA_DIR", "RHIZA_LOCAL", "RHIZA_CLUSTER_MEMBERS", "RHIZA_OBJSTORE_DURABILITY", "RHIZA_PEER_TOKEN"} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, "test")
			if _, _, err := storageConfig(false); err == nil || !strings.Contains(err.Error(), "conflicts with "+key) {
				t.Fatalf("mixed PVC: %v", err)
			}
		})
	}
}

func TestManagedGenerationGuard(t *testing.T) {
	clearStorageEnv(t)
	const key = "RHIZA_GENERATION_GUARD"
	t.Setenv("RHIZA_CLUSTER_UID", "uid")
	t.Setenv(key, "async-guard-v1")
	if _, _, err := storageConfig(false); err == nil {
		t.Fatal("guard bypassed approval")
	}
	t.Setenv(managedApproval, "true")
	for _, version := range []string{"async-guard-v1", "before-ack-guard-v1", "", "invalid"} {
		t.Setenv(key, version)
		cfg, managed, err := storageConfig(false)
		want := version == "async-guard-v1" || version == "before-ack-guard-v1"
		if cfg != nil || managed != want || (err == nil) != want || os.Getenv(key) != version {
			t.Errorf("%q managed=%v err=%v", version, managed, err)
		}
	}
	nativeDirect(t, t.TempDir())
	t.Setenv(key, "async-guard-v1")
	if _, _, err := storageConfig(false); err == nil {
		t.Fatal("direct accepted generation guard")
	}
}
