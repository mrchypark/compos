package store

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

type appWithoutRecovery struct {
	managedruntime.App
	closes int
}

func (a *appWithoutRecovery) Close() error { a.closes++; return nil }

func TestManagedAppRequiresRecoveryBeforeMigration(t *testing.T) {
	a := new(appWithoutRecovery)
	s, err := initializeManagedApp(context.Background(), a)
	if s != nil || err == nil || !strings.Contains(err.Error(), "RecoverRequest") || a.closes != 1 {
		t.Fatalf("store=%v error=%v closes=%d", s, err, a.closes)
	}
}

func setDirectLocalAsyncEnv(t *testing.T, dir string) {
	t.Helper()
	// Never inherit operator identity or remote backup credentials.
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "RHIZA_") {
			t.Setenv(key, "")
			if err := os.Unsetenv(key); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Setenv("RHIZA_APP_MODE", "direct")
	t.Setenv("RHIZA_DATA_DIR", dir)
	t.Setenv("RHIZA_CLUSTER_ID", "compos-app")
	t.Setenv("RHIZA_NODE_ID", "n1")
	t.Setenv("RHIZA_LOCAL", "true")
	t.Setenv("RHIZA_OBJSTORE_DURABILITY", "async")
}
func TestDirectRhizaApp(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	setDirectLocalAsyncEnv(t, dir)
	cfg, err := managedruntime.AppConfigFromEnvironment()
	if err != nil || cfg == nil || !cfg.Local || cfg.ObjStoreDurability != "async" {
		t.Fatalf("expected direct Local async configuration: %v", err)
	}
	t.Setenv("COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA", "true")
	if s, err := OpenManagedRhiza(ctx); s != nil || err == nil || !strings.Contains(err.Error(), "cannot use direct") {
		t.Fatalf("managed mismatch: %v", err)
	}
	for i := 0; i < 2; i++ {
		func() {
			s, err := OpenDirectRhizaApp(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
			}()
			if s.Path() != dir || s.ClusterID() != "compos-app" || s.ExperimentalManaged() || !s.Ready() {
				t.Fatalf("path=%s cluster=%s ready=%v", s.Path(), s.ClusterID(), s.Ready())
			}
			if i == 0 {
				if _, err := s.ExecAffected(ctx, "app-write", "INSERT INTO workspaces(id,key,name,version,created_at,updated_at) VALUES('app','app','App',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"); err != nil {
					t.Fatal(err)
				}
			}
			var name string
			if err := s.ReadRow(ctx, ReadLinearizable, "SELECT name FROM workspaces WHERE id='app'").Scan(&name); err != nil || name != "App" {
				t.Fatalf("name=%q err=%v", name, err)
			}
		}()
	}
	t.Setenv("RHIZA_APP_MODE", "managed")
	if s, err := OpenDirectRhizaApp(ctx); s != nil || err == nil {
		t.Fatalf("direct mismatch: %v", err)
	}
}

type recoveryAppProbe struct {
	managedruntime.App
	selector network.RequestStatusRequest
	closeErr error
}

func (*recoveryAppProbe) Migrate(context.Context, []rhiza.Migration) error { return nil }
func (*recoveryAppProbe) Query(context.Context, rhiza.QueryRequest) (rhiza.QueryResponse, error) {
	return rhiza.QueryResponse{AppliedSlot: 1, Rows: [][]any{{SchemaIdentity}}}, nil
}
func (a *recoveryAppProbe) Close() error { return a.closeErr }
func (a *recoveryAppProbe) RecoverRequest(_ context.Context, req network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
	a.selector = req
	receipt := committedReceipt()
	return managedsql.RecoveryResult{Kind: "sql", RequestID: []byte("original"), SQL: &receipt}, nil
}
func TestManagedAppRecoveryAndClose(t *testing.T) {
	ctx := context.Background()
	a := &recoveryAppProbe{closeErr: errors.New("close failed")}
	s, err := initializeManagedApp(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	s.pendingSQL = "original"
	_, err = s.RecoverManagedSQL(ctx, "original")
	if err != nil || a.selector.Kind != "sql" || a.selector.RequestID != "original" || s.pendingSQL != "" {
		t.Errorf("selector=%+v err=%v", a.selector, err)
	}
	if err := s.Close(); !errors.Is(err, a.closeErr) {
		t.Fatalf("close: %v", err)
	}
}

// Async ACK alone is not a restore point. Only test publication after Close.
func TestDirectRhizaAppAsyncRestore(t *testing.T) {
	for _, provider := range releaseProviders() {
		t.Run(provider, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			root := t.TempDir()
			setDirectLocalAsyncEnv(t, filepath.Join(root, "writer"))
			var want rhiza.Config
			configureReleaseProvider(t, ctx, provider, &want)
			t.Setenv("RHIZA_OBJSTORE_PROVIDER", provider)
			if provider != "filesystem" {
				t.Setenv("RHIZA_OBJSTORE_BUCKET", want.ObjStoreBucket)
			}
			switch provider {
			case "filesystem":
				t.Setenv("RHIZA_OBJSTORE_DIR", want.ObjStoreDir)
			case "s3":
				t.Setenv("RHIZA_OBJSTORE_ENDPOINT", want.ObjStoreEndpoint)
				t.Setenv("RHIZA_OBJSTORE_REGION", want.ObjStoreRegion)
				t.Setenv("RHIZA_OBJSTORE_INSECURE", "true")
				t.Setenv("RHIZA_OBJSTORE_ACCESS_KEY", want.ObjStoreAccessKey)
				t.Setenv("RHIZA_OBJSTORE_SECRET_KEY", want.ObjStoreSecretKey)
			case "azure":
				t.Setenv("RHIZA_OBJSTORE_AZURE_STORAGE_ACCOUNT", want.ObjStoreAzureStorageAccount)
				t.Setenv("RHIZA_OBJSTORE_AZURE_CONNECTION_STRING", want.ObjStoreAzureConnectionString)
			case "gcs":
				if os.Getenv("STORAGE_EMULATOR_HOST") != "http://"+os.Getenv("COMPOS_RELEASE_GCS_ENDPOINT") {
					t.Fatal("wrong GCS emulator")
				}
			default:
				t.Fatal("unrecognized provider")
			}
			for _, phase := range []string{"writer", "restore"} {
				dir := filepath.Join(root, phase)
				t.Setenv("RHIZA_DATA_DIR", dir)
				if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("%s root must not exist: %v", phase, err)
				}
				cfg, err := managedruntime.AppConfigFromEnvironment()
				if err != nil {
					t.Fatal(err)
				}
				if cfg == nil || !cfg.Local || cfg.DataDir != dir || cfg.ObjStoreDurability != "async" || cfg.ObjStoreProvider != provider || cfg.ObjStoreBucket != want.ObjStoreBucket || cfg.ObjStoreDir != want.ObjStoreDir || cfg.ObjStoreEndpoint != want.ObjStoreEndpoint || cfg.ObjStoreAzureConnectionString != want.ObjStoreAzureConnectionString || cfg.ObjStoreAzureStorageAccount != want.ObjStoreAzureStorageAccount {
					t.Fatalf("%s native storage configuration mismatch", phase)
				}
				if provider == "s3" && (!cfg.ObjStoreInsecure || cfg.ObjStoreRegion != want.ObjStoreRegion || cfg.ObjStoreAccessKey != want.ObjStoreAccessKey || cfg.ObjStoreSecretKey != want.ObjStoreSecretKey) {
					t.Fatal("wrong S3 settings")
				}
				s, err := OpenDirectRhizaApp(ctx)
				if err != nil {
					t.Fatalf("%s open: %v", phase, err)
				}
				if phase == "writer" {
					err = s.Exec(ctx, "publish", "INSERT INTO workspaces(id,key,name,version,created_at,updated_at) VALUES('published','published','Published',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')")
				} else {
					var name string
					err = s.ReadRow(ctx, ReadLinearizable, "SELECT name FROM workspaces WHERE id='published'").Scan(&name)
					if name != "Published" {
						t.Errorf("restored name=%q", name)
					}
				}
				if err = errors.Join(err, s.Close()); err != nil {
					t.Fatalf("%s operation or close: %v", phase, err)
				}
			}
		})
	}
}

func (*recoveryAppProbe) GuardProbe(_ context.Context, auth, nonce string) (network.RecoveryProbe, error) {
	if auth != "Bearer operator" || nonce != strings.Repeat("a", 64) {
		return network.RecoveryProbe{}, managedsql.ErrGuardProbeForbidden
	}
	return network.RecoveryProbe{}, nil
}

func TestManagedGuardProbe(t *testing.T) {
	s, err := initializeManagedApp(context.Background(), new(recoveryAppProbe))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	path := "/recovery/probe?nonce=" + strings.Repeat("a", 64)
	for _, tc := range []struct {
		db        *Store
		url, auth string
		want      int
	}{
		{s, path, "", 403},
		{s, path, "Bearer wrong", 403},
		{s, path + "&extra=1", "Bearer operator", 403},
		{s, path, "Bearer operator", 200},
		{s, path + "&flush=1", "Bearer operator", 200},
		{s, path + "&flush=1", "", 403},
		{s, path + "&flush=1", "Bearer wrong", 403},
		{s, path + "&flush=0", "Bearer operator", 403},
		{s, path + "&flush=1&flush=1", "Bearer operator", 403},
		{new(Store), path + "&flush=1", "Bearer operator", 404},
		{s, "/readyz", "", 404},
		{new(Store), path, "Bearer operator", 404},
	} {
		req := httptest.NewRequest("GET", tc.url, nil)
		if tc.auth != "" {
			req.Header.Set("Authorization", tc.auth)
		}
		w := httptest.NewRecorder()
		tc.db.WithGuardProbe(http.NotFoundHandler()).ServeHTTP(w, req)
		if w.Code != tc.want || (tc.want == 200 && w.Header().Get("Cache-Control") != "no-store") {
			t.Errorf("%s: got %d, want %d", tc.url, w.Code, tc.want)
		}
	}
}
