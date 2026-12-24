package store

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
	"github.com/ncruces/go-sqlite3/ext/fts5"
)

const (
	SchemaIdentity = "compos-go-sqlite-authless-v8"
)

//go:embed schema.sql
var schemaSQL string

type Store struct {
	path            string
	close           func() error
	kind            string
	cluster         string
	rhiza           *rhiza.DB
	runtime         rhizaRuntime
	ready           func(context.Context) error
	recoverSQL      func(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error)
	managedSQLInit  sync.Once
	managedSQLGate  chan struct{}
	pendingSQL      string
	pendingMismatch bool
}

type rhizaRuntime interface {
	Execute(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error)
	Query(context.Context, rhiza.QueryRequest) (rhiza.QueryResponse, error)
	Migrate(context.Context, []rhiza.Migration) error
}

func splitSchema() ([]string, error) {
	db, err := sqlite3driver.Open(":memory:", fts5.Register)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	conn, err := db.Conn(context.Background())
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	var statements []string
	err = conn.Raw(func(raw any) error {
		driverConn, ok := raw.(sqlite3driver.Conn)
		if !ok {
			return fmt.Errorf("unexpected sqlite driver connection %T", raw)
		}
		rest := schemaSQL
		for strings.TrimSpace(rest) != "" {
			stmt, tail, err := driverConn.Raw().Prepare(rest)
			if err != nil {
				return err
			}
			consumed := strings.TrimSpace(rest[:len(rest)-len(tail)])
			rest = tail
			if stmt == nil {
				continue
			}
			if err := stmt.Exec(); err != nil {
				stmt.Close()
				return err
			}
			if err := stmt.Close(); err != nil {
				return err
			}
			if !strings.HasPrefix(strings.ToUpper(consumed), "PRAGMA ") {
				statements = append(statements, consumed)
			}
		}
		return nil
	})
	return statements, err
}

func (s *Store) Close() error {
	if s.close != nil {
		return s.close()
	}
	return nil
}

func (s *Store) Kind() string              { return s.kind }
func (s *Store) ExperimentalManaged() bool { return s.recoverSQL != nil }
func (s *Store) ClusterID() string         { return s.cluster }

func (s *Store) Ready() bool {
	if s.ready == nil {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.ready(ctx) == nil
}

func (s *Store) Path() string { return s.path }

func (s *Store) Health(ctx context.Context) error {
	if !s.Ready() {
		return errors.New("embedded Rhiza is not ready")
	}
	var foreignKeys int
	if err := s.ReadRow(ctx, ReadLocal, `PRAGMA foreign_keys`).Scan(&foreignKeys); err != nil {
		return err
	}
	if foreignKeys != 1 {
		return errors.New("sqlite foreign_keys is disabled")
	}
	return nil
}

func FormatTime(value time.Time) string {
	return value.UTC().Format(time.RFC3339Nano)
}
