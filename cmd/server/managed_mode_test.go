package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestManagedIntentDoesNotCreateSQLite(t *testing.T) {
	if os.Getenv("COMPOS_TEST_MANAGED_CHILD") == "true" {
		os.Args = os.Args[:1]
		if arg := os.Getenv("COMPOS_TEST_ARG"); arg != "" {
			os.Args = append(os.Args, arg)
		}
		main()
		return
	}
	for _, tc := range []struct{ name, setting, expected string }{
		{"missing identity", "RHIZA_APP_MODE=managed", "requires RHIZA_CLUSTER_UID"},
		{"missing approval", "RHIZA_CLUSTER_UID=uid", managedApproval},
		{"approval alone", managedApproval + "=true", "RHIZA_APP_MODE"},
		{"misspelled mode", "RHIZA_APP_MDOE=direct", "RHIZA_APP_MODE"},
		{"unknown mode", "RHIZA_APP_MODE=driect", "RHIZA_APP_MODE"},
		{"retired mode", "COMPOS_RHIZA_MANAGED=true", "retired"},
		{"empty retired setting", "COMPOS_RHIZA_DATA_DIR=", "retired"},
		{"retired flag", "COMPOS_TEST_ARG=-rhiza-data=data", "flag provided but not defined"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestManagedIntentDoesNotCreateSQLite$")
			cmd.Dir = t.TempDir()
			cmd.Env = []string{"COMPOS_TEST_MANAGED_CHILD=true", tc.setting}
			output, err := cmd.CombinedOutput()
			if ctx.Err() != nil || err == nil || !strings.Contains(string(output), tc.expected) {
				t.Fatalf("error=%v context=%v output=%s", err, ctx.Err(), output)
			}
			if _, err := os.Stat(filepath.Join(cmd.Dir, "compos.sqlite")); !os.IsNotExist(err) {
				t.Fatalf("unexpected SQLite fallback: %v", err)
			}
		})
	}
}
