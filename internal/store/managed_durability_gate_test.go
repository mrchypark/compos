package store

import (
	"context"
	"errors"
	"testing"
)

func TestManagedOpenFailsClosedBeforeRuntimeOrMigration(t *testing.T) {
	for _, value := range []string{"", "false", "TRUE", "1"} {
		t.Setenv("COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA", value)
		s, err := OpenManagedRhiza(context.Background())
		if s != nil || !errors.Is(err, ErrManagedDurabilityUnverified) {
			t.Fatalf("flag=%q store=%v error=%v; want durability gate", value, s, err)
		}
	}
}

func TestManagedExperimentalFlagReachesRuntimeValidation(t *testing.T) {
	t.Setenv("COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA", "true")
	t.Setenv("RHIZA_APP_MODE", "invalid-test-mode")
	s, err := OpenManagedRhiza(context.Background())
	if s != nil || err == nil || errors.Is(err, ErrManagedDurabilityUnverified) {
		t.Fatalf("store=%v error=%v; expected runtime validation failure", s, err)
	}
}
