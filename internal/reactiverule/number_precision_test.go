package reactiverule

import (
	"encoding/json"
	"testing"
)

func TestLargeNumericPredicateDoesNotRound(t *testing.T) {
	for _, tc := range []struct {
		op   string
		want bool
	}{{"==", false}, {"!=", true}, {">", true}, {"<", false}} {
		matched, err := Match(map[string]any{tc.op: []any{json.Number("9007199254740993"), json.Number("9007199254740992")}}, nil)
		if err != nil || matched != tc.want {
			t.Fatalf("op=%s matched=%v err=%v", tc.op, matched, err)
		}
	}
}

func TestNumericMembershipTreatsEqualNumbersAsEqual(t *testing.T) {
	matched, err := Match(map[string]any{"in": []any{json.Number("1.0"), []any{1, 2}}}, nil)
	if err != nil || !matched {
		t.Fatalf("matched=%v error=%v", matched, err)
	}
}
