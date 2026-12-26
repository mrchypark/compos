package kernel

import "testing"

func TestIntentDigestPreservesNumbersAndRejectsAmbiguousJSON(t *testing.T) {
	t.Parallel()
	a, err := intentDigestV2([]byte(`{"x":9007199254740992,"nested":{"a":1}}`))
	if err != nil {
		t.Fatal(err)
	}
	b, err := intentDigestV2([]byte(`{"nested":{"a":1},"x":9007199254740993}`))
	if err != nil || a == b {
		t.Fatalf("digest collision: %q %q %v", a, b, err)
	}
	c, err := intentDigestV2([]byte(` { "nested": {"a":1}, "x":9007199254740992 } `))
	if err != nil || a != c {
		t.Fatalf("canonical mismatch: %q %q %v", a, c, err)
	}
	for _, value := range []string{`{} {}`, `{"x":`} {
		if _, err := intentDigestV2([]byte(value)); err == nil {
			t.Fatalf("accepted ambiguous input %s", value)
		}
	}
	d1, err := intentDigestV2([]byte(`{"x":1,"x":2}`))
	if err != nil {
		t.Fatal(err)
	}
	d2, err := intentDigestV2([]byte(`{"x":0,"x":2}`))
	if err != nil || d1 == d2 {
		t.Fatalf("duplicate-key input identity lost: %s %s %v", d1, d2, err)
	}
}
