package main

import (
	"testing"
)

func TestTopologyLabel(t *testing.T) {
	for _, test := range []struct {
		storage string
		members int
		want    string
	}{
		{"sqlite", 0, "standalone/sqlite"},
		{"rhiza", 0, "standalone/rhiza"},
		{"rhiza", 1, "standalone/rhiza"},
		{"rhiza", 2, "ha/rhiza"},
	} {
		if got := topologyLabel(test.storage, test.members); got != test.want {
			t.Fatalf("%s/%d = %q, want %q", test.storage, test.members, got, test.want)
		}
	}
}
