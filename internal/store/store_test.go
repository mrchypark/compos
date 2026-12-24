package store

import (
	"context"
	"testing"
)

func TestOpenLocalRhizaInitializesStrictSchemaAndUsesForeignKeys(t *testing.T) {
	ctx := context.Background()
	s, err := OpenLocalRhiza(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if s.Kind() != "rhiza" || s.ClusterID() != "compos-local" {
		t.Fatalf("kind=%q cluster=%q", s.Kind(), s.ClusterID())
	}
	var identity string
	if err := s.ReadRow(ctx, ReadLinearizable, `SELECT identity FROM schema_metadata WHERE id=1`).Scan(&identity); err != nil {
		t.Fatal(err)
	}
	if identity != SchemaIdentity {
		t.Fatalf("identity = %q", identity)
	}
	for _, table := range []string{"workspace_memberships", "auth_provider_identities", "auth_sessions", "actor_capabilities", "person_binding_claims", "knowledge_documents", "knowledge_relations", "ontology_groundings"} {
		var count int
		if err := s.ReadRow(ctx, ReadLinearizable, `SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?`, table).Scan(&count); err != nil || count != 0 {
			t.Fatalf("retired table %s count=%d err=%v", table, count, err)
		}
	}
	var templates int
	if err := s.ReadRow(ctx, ReadLinearizable, `SELECT COUNT(*) FROM sqlite_master WHERE name='object_type_templates'`).Scan(&templates); err != nil || templates != 0 {
		t.Fatalf("retired template table count=%d err=%v", templates, err)
	}
	if err := s.Health(ctx); err != nil {
		t.Fatalf("health failed: %v", err)
	}
}

func TestJSONChecksRejectInvalidPayload(t *testing.T) {
	ctx := context.Background()
	s, err := OpenLocalRhiza(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Exec(ctx, "json-check-ws",
		`INSERT INTO workspaces(id,key,name,created_at,updated_at) VALUES('w','w','W','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	if err := s.Exec(ctx, "json-check-bad", `INSERT INTO object_types(
		id,workspace_id,key,singular,plural,field_schema_json,relation_schema_json,
		created_at,updated_at,created_by_principal_id,updated_by_principal_id
	) VALUES('t','w','things','thing','things','{broken','{}','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z','p','p')`); err == nil {
		t.Fatal("expected invalid JSON rejection")
	}
}

func TestTimestampChecksRejectUnixSeconds(t *testing.T) {
	ctx := context.Background()
	s, err := OpenLocalRhiza(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Exec(ctx, "ts-check-bad", `INSERT INTO workspaces(id,key,name,created_at,updated_at) VALUES('w','w','W','1710000000','1710000000')`); err == nil {
		t.Fatal("expected Unix timestamp rejection")
	}
}
