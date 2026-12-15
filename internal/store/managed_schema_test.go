package store

import (
	"testing"

	"github.com/mrchypark/rhiza/pkg/materializer"
)

func TestManagedSchemaDefinitionsAreAccepted(t *testing.T) {
	plan, err := rhizaSchemaMigrations()
	if err != nil {
		t.Fatal(err)
	}
	for _, migration := range plan {
		if err := materializer.ValidateMigrationDefinition(migration); err != nil {
			t.Fatalf("migration %d: %v", migration.Version, err)
		}
	}
}
