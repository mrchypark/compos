package server

import (
	"encoding/json"
	"testing"
)

func TestWorkflowNumericEqualityAndReactiveIntegralDecimal(t *testing.T) {
	t.Parallel()
	state := &workflowState{root: map[string]any{"n": json.Number("1.0")}}
	got, err := workflowCondition(map[string]any{"left": "$.root.n", "operator": "eq", "right": 1}, state)
	if err != nil || !got {
		t.Fatalf("workflow equal=%v error=%v", got, err)
	}
	if v, ok := intValue(json.Number("1.0")); !ok || v != 1 {
		t.Fatalf("integer=%d ok=%v", v, ok)
	}
	if _, ok := intValue(json.Number("1.5")); ok {
		t.Fatal("fraction accepted")
	}
}

func TestCallbackDigestIsLosslessAndLegacyUnresolved(t *testing.T) {
	t.Parallel()
	a := callbackResultDigest("succeeded", map[string]any{"n": json.Number("9007199254740992")}, "", "")
	b := callbackResultDigest("succeeded", map[string]any{"n": json.Number("9007199254740993")}, "", "")
	if a == b {
		t.Fatal("large integers collided")
	}
	if same, err := compareCallbackDigest(a, b); err != nil || same {
		t.Fatalf("same=%v err=%v", same, err)
	}
	for _, legacy := range []string{"", "sha256:legacy"} {
		if same, err := compareCallbackDigest(legacy, a); err == nil || same {
			t.Fatalf("legacy=%q same=%v err=%v", legacy, same, err)
		}
	}
}
