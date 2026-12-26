package kernel

import (
	"errors"
	"testing"

	"github.com/mrchypark/rhiza"
)

func TestManagedQuorumUnavailableDoesNotEncourageResubmission(t *testing.T) {
	t.Parallel()
	var commandErr *CommandError
	err := managedRhizaAvailabilityError(rhiza.ErrQuorumUnavailable, true)
	if !errors.As(err, &commandErr) || commandErr.Outcome != "quorum_unavailable" || commandErr.Retryable {
		t.Fatalf("error=%v", err)
	}
}
