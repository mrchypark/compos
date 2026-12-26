package kernel

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/mrchypark/compos/internal/store"
)

func TestRhizaConflictingBusinessIntentRaceHasOneEffect(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := openRhizaKernelStore(t, ctx, "ledger-intent-race")
	defer s.Close()
	commands := []Command{
		command("race-a", "one-business-key", "object_type.define", "object_type", nil, map[string]any{"key": "race-a", "singular": "A", "plural": "As", "field_schema": map[string]any{"type": "object"}}),
		command("race-b", "one-business-key", "object_type.define", "object_type", nil, map[string]any{"key": "race-b", "singular": "B", "plural": "Bs", "field_schema": map[string]any{"type": "object"}}),
	}
	start := make(chan struct{})
	errs := make(chan error, len(commands))
	var wg sync.WaitGroup
	for _, c := range commands {
		wg.Add(1)
		go func(c Command) {
			defer wg.Done()
			<-start
			_, err := testStoreExecutor(s).Execute(ctx, "dev", c)
			errs <- err
		}(c)
	}
	close(start)
	wg.Wait()
	close(errs)
	success, conflict := 0, 0
	for err := range errs {
		if err == nil {
			success++
			continue
		}
		var ce *CommandError
		if errors.As(err, &ce) && ce.Outcome == "idempotency_conflict" {
			conflict++
			continue
		}
		t.Fatalf("unexpected error: %v", err)
	}
	var ledger, effects, outbox, activities, projection int
	err := s.ReadRow(ctx, store.ReadLinearizable, `SELECT (SELECT COUNT(*) FROM command_ledger WHERE idempotency_key='one-business-key'), (SELECT COUNT(*) FROM object_types WHERE key IN ('race-a','race-b')), (SELECT COUNT(*) FROM outbox_events WHERE command_id IN ('race-a','race-b')), (SELECT COUNT(*) FROM activities WHERE command_id IN ('race-a','race-b')), (SELECT COUNT(*) FROM projection_events WHERE command_id IN ('race-a','race-b'))`).Scan(&ledger, &effects, &outbox, &activities, &projection)
	if err != nil || success != 1 || conflict != 1 || ledger != 1 || effects != 1 || outbox != 1 || activities != 1 || projection != 1 {
		t.Fatalf("success=%d conflict=%d ledger=%d effects=%d outbox=%d activities=%d projection=%d err=%v", success, conflict, ledger, effects, outbox, activities, projection, err)
	}
}
