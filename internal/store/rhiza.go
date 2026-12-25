package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

// OpenLocalRhiza starts a single-node embedded Rhiza Local store in dataDir.
func OpenLocalRhiza(ctx context.Context, dataDir string) (*Store, error) {
	if strings.TrimSpace(dataDir) == "" {
		return nil, errors.New("rhiza data directory is required")
	}
	return OpenRhiza(ctx, rhiza.Config{
		Local:              true,
		DataDir:            dataDir,
		ClusterID:          "compos-local",
		NodeID:             "node-1",
		ObjStoreDurability: rhiza.ObjectStoreDurabilityAsync,
	})
}

// OpenRhiza starts an embedded Rhiza SQL node. No public database listener is opened.
func OpenRhiza(ctx context.Context, config rhiza.Config) (*Store, error) {
	cluster, err := rhiza.Open(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("open embedded rhiza: %w", err)
	}
	s := &Store{path: config.DataDir, kind: "rhiza", cluster: config.ClusterID, rhiza: cluster, runtime: cluster,
		ready: func(context.Context) error {
			if !cluster.Ready() {
				return errors.New("rhiza not ready")
			}
			return nil
		}}
	s.close = cluster.Close
	return s.initializeDirectRhiza(ctx, config)
}

// OpenDirectRhizaApp opens the SDK's direct environment or PVC configuration.
// Keep the environment and mounted configuration stable throughout startup.
func OpenDirectRhizaApp(ctx context.Context) (*Store, error) {
	config, err := managedruntime.AppConfigFromEnvironment()
	if err != nil {
		return nil, fmt.Errorf("direct Rhiza configuration: %w", err)
	}
	if config == nil {
		return nil, errors.New("direct Rhiza requires RHIZA_APP_MODE=direct")
	}
	app, err := managedruntime.OpenAppFromEnvironment(ctx)
	if err != nil {
		return nil, fmt.Errorf("open direct Rhiza app: %w", err)
	}
	s := &Store{path: config.DataDir, kind: "rhiza", cluster: config.ClusterID,
		runtime: app, ready: app.Ready, close: app.Close}
	return s.initializeDirectRhiza(ctx, *config)
}

func (s *Store) initializeDirectRhiza(ctx context.Context, config rhiza.Config) (*Store, error) {
	for {
		err := s.initializeRhiza(ctx)
		if err == nil {
			break
		}
		if len(config.Members) <= 1 || (!errors.Is(err, rhiza.ErrNotReady) &&
			!errors.Is(err, rhiza.ErrQuorumUnavailable) &&
			!errors.Is(err, rhiza.ErrDurabilityUnavailable) &&
			!errors.Is(err, rhiza.ErrCommitUnknown)) {
			return nil, errors.Join(err, s.Close())
		}
		select {
		case <-ctx.Done():
			return nil, errors.Join(err, ctx.Err(), s.Close())
		case <-time.After(20 * time.Millisecond):
		}
	}
	return s, nil
}

// OpenManagedRhiza is available only for explicitly unsafe isolated tests.
func OpenManagedRhiza(ctx context.Context) (*Store, error) {
	if os.Getenv("COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA") != "true" {
		return nil, ErrManagedDurabilityUnverified
	}
	return openManagedRhizaUnverified(ctx)
}

// ErrManagedDurabilityUnverified identifies the managed-mode startup gate.
var ErrManagedDurabilityUnverified = errors.New("managed Rhiza disabled: cross-process mutation recovery is not established")

// openManagedRhizaUnverified is unsafe across Pod/process loss and is only
// reachable through the explicit experimental gate above.
func openManagedRhizaUnverified(ctx context.Context) (*Store, error) {
	config, err := managedruntime.AppConfigFromEnvironment()
	if err != nil {
		return nil, fmt.Errorf("managed Rhiza configuration: %w", err)
	}
	if config != nil {
		return nil, errors.New("managed Rhiza cannot use direct configuration")
	}
	app, err := managedruntime.OpenAppFromEnvironment(ctx)
	if err != nil {
		return nil, fmt.Errorf("open managed rhiza: %w", err)
	}
	return initializeManagedApp(ctx, app)
}

// WithGuardProbe uses the same managed App as SQL and request recovery.
func (s *Store) WithGuardProbe(next http.Handler) http.Handler {
	app, ok := s.runtime.(managedruntime.App)
	if !ok || !s.ExperimentalManaged() {
		return next
	}
	return managedruntime.WithGuardProbe(next, app)
}

type watchTablesRuntime interface {
	WatchTables(tables ...string) (<-chan uint64, func(), error)
}

// WatchTables subscribes to zero-consensus local apply notifications whenever a
// committed batch modifies any of the named tables (or a checkpoint restore
// advances the tip). Returns a nil channel and false when the underlying
// runtime does not expose WatchTables or is already closed.
func (s *Store) WatchTables(tables ...string) (<-chan uint64, func(), bool) {
	watcher, ok := s.runtime.(watchTablesRuntime)
	if !ok {
		return nil, func() {}, false
	}
	ch, stop, err := watcher.WatchTables(tables...)
	if err != nil {
		return nil, func() {}, false
	}
	return ch, stop, true
}

func initializeManagedApp(ctx context.Context, app managedruntime.App) (*Store, error) {
	recovery, ok := app.(interface {
		RecoverRequest(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error)
	})
	if !ok {
		return nil, errors.Join(errors.New("managed Rhiza app lacks RecoverRequest"), app.Close())
	}
	s := &Store{kind: "rhiza", cluster: "operator-managed", runtime: app, ready: app.Ready, close: app.Close, recoverSQL: recovery.RecoverRequest}
	plan, err := rhizaSchemaMigrations()
	if err == nil {
		err = app.Migrate(ctx, plan)
	}
	if err == nil {
		err = s.initializeRhiza(ctx)
	}
	if err != nil {
		return nil, errors.Join(err, app.Close())
	}
	return s, nil
}

func (s *Store) initializeRhiza(ctx context.Context) error {
	var identity string
	err := s.ReadRow(ctx, ReadLinearizable, `SELECT identity FROM schema_metadata WHERE id = 1`).Scan(&identity)
	if strings.Contains(fmt.Sprint(err), "no such table") {
		migrations, splitErr := rhizaSchemaMigrations()
		if splitErr != nil {
			return fmt.Errorf("split Rhiza schema: %w", splitErr)
		}
		if err := s.runtime.Migrate(ctx, migrations); err != nil {
			return fmt.Errorf("initialize Rhiza schema: %w", err)
		}
		err = s.ReadRow(ctx, ReadLinearizable, `SELECT identity FROM schema_metadata WHERE id = 1`).Scan(&identity)
	}
	if errors.Is(err, sql.ErrNoRows) || strings.Contains(fmt.Sprint(err), "no such table") {
		return fmt.Errorf("refusing legacy or partially initialized Rhiza database without schema identity: %w", err)
	}
	if err != nil {
		return fmt.Errorf("read Rhiza schema identity: %w", err)
	}
	if identity != SchemaIdentity {
		return fmt.Errorf("unsupported Rhiza schema identity %q", identity)
	}
	return nil
}

func rhizaSchemaMigrations() ([]rhiza.Migration, error) {
	statements, err := splitSchema()
	if err != nil {
		return nil, err
	}
	if len(statements) == 0 || !strings.HasPrefix(statements[0], "CREATE TABLE schema_metadata (") {
		return nil, errors.New("schema must start with schema_metadata")
	}
	var migrations []rhiza.Migration
	for start := 1; start < len(statements); start += 64 {
		var batch []rhiza.SQLStatement
		for _, statement := range statements[start:min(start+64, len(statements))] {
			batch = append(batch, rhiza.SQLStatement{SQL: statement})
		}
		migrations = append(migrations, rhiza.Migration{
			Version: int64(len(migrations) + 1), Name: fmt.Sprintf("compos-schema-v1-%d", len(migrations)+1), Statements: batch,
		})
	}
	// Publish readiness only after all DDL, with table and identity in one transaction.
	migrations = append(migrations, rhiza.Migration{
		Version: int64(len(migrations) + 1), Name: fmt.Sprintf("compos-schema-v1-%d", len(migrations)+1),
		Statements: []rhiza.SQLStatement{
			{SQL: statements[0]},
			{SQL: `INSERT INTO schema_metadata(id, identity, applied_at) VALUES (1, '` + SchemaIdentity + `', '1970-01-01T00:00:00Z')`},
		},
	})
	return migrations, nil
}

func compactSQLRequestID(requestID string) string {
	if requestID == "" {
		requestID = uuid.NewString()
	}
	if len(requestID) <= 64 {
		return requestID
	}
	sum := sha256.Sum256([]byte(requestID))
	return hex.EncodeToString(sum[:])
}
