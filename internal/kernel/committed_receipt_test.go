package kernel

import (
	"errors"
	"strings"
	"testing"
)

func TestCommittedReceiptReadFailureIsNotRetryable(t *testing.T) {
	t.Parallel()
	_, err := committedReceiptResult(Receipt{}, errors.New("read unavailable"))
	var e *CommandError
	if !errors.As(err, &e) || e.Outcome != "commit_unknown" || e.Retryable || !strings.Contains(e.Message, "read-only") {
		t.Fatalf("error=%v", err)
	}
}
