package kernel

import (
	"encoding/json"
	"testing"
)

func TestNumericSchemaEqualityAndPreciseBounds(t *testing.T) {
	t.Parallel()
	if err := validateFieldValue(json.Number("1.0"), map[string]any{"type": "number", "enum": []any{1}}, "value"); err != nil {
		t.Fatalf("enum: %v", err)
	}
	array := map[string]any{"type": "array", "uniqueItems": true, "items": map[string]any{"type": "number"}}
	if err := validateFieldValue([]any{json.Number("1.0"), json.Number("1")}, array, "value"); err == nil {
		t.Fatal("numeric duplicate accepted")
	}
	field := map[string]any{"type": "integer", "minimum": json.Number("9007199254740993"), "maximum": json.Number("9007199254740993")}
	if err := validateFieldValue(json.Number("9007199254740993"), field, "value"); err != nil {
		t.Fatalf("exact bound: %v", err)
	}
	if err := validateFieldValue(json.Number("9007199254740992"), field, "value"); err == nil {
		t.Fatal("below minimum accepted")
	}
	if err := validateFieldValue(json.Number("9007199254740994"), field, "value"); err == nil {
		t.Fatal("above maximum accepted")
	}
	if err := validateRegisteredSchema("schema", map[string]any{"type": "number", "minimum": json.Number("9007199254740993"), "maximum": json.Number("9007199254740992")}, 0); err == nil {
		t.Fatal("inverted bounds accepted")
	}
	if err := validateRegisteredSchema("schema", map[string]any{"type": "number", "minimum": json.Number("1e1000000")}, 0); err == nil {
		t.Fatal("unsupported bound accepted")
	}
	if err := validateFieldValue(json.Number("1e-10001"), map[string]any{"type": "number", "minimum": json.Number("1")}, "value"); err == nil {
		t.Fatal("uncomparable underflow accepted")
	}
}
