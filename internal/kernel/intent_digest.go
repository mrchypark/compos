package kernel

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

var errDuplicateIntentKey = errors.New("duplicate JSON object key")

// intentDigestV2 preserves numeric tokens. Object keys are sorted, except
// duplicate-key documents use exact bytes to avoid erasing their ambiguity.
func intentDigestV2(raw []byte) (string, error) {
	if !json.Valid(raw) {
		return "", errors.New("invalid JSON")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	v, err := intentValue(d)
	if err != nil {
		if errors.Is(err, errDuplicateIntentKey) {
			sum := sha256.Sum256(raw)
			return fmt.Sprintf("sha256:v2:raw:%x", sum), nil
		}
		return "", err
	}
	if _, err := d.Token(); err != io.EOF {
		return "", errors.New("invalid trailing JSON")
	}
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return fmt.Sprintf("sha256:v2:%x", sum), nil
}

func intentValue(d *json.Decoder) (any, error) {
	t, err := d.Token()
	if err != nil {
		return nil, err
	}
	delim, ok := t.(json.Delim)
	if !ok {
		return t, nil
	}
	switch delim {
	case '{':
		m := map[string]any{}
		for d.More() {
			keyToken, err := d.Token()
			if err != nil {
				return nil, err
			}
			key, ok := keyToken.(string)
			if !ok {
				return nil, errors.New("invalid object key")
			}
			if _, exists := m[key]; exists {
				return nil, errDuplicateIntentKey
			}
			value, err := intentValue(d)
			if err != nil {
				return nil, err
			}
			m[key] = value
		}
		end, err := d.Token()
		if err != nil || end != json.Delim('}') {
			return nil, errors.New("invalid object")
		}
		return m, nil
	case '[':
		var a []any
		for d.More() {
			value, err := intentValue(d)
			if err != nil {
				return nil, err
			}
			a = append(a, value)
		}
		end, err := d.Token()
		if err != nil || end != json.Delim(']') {
			return nil, errors.New("invalid array")
		}
		if a == nil {
			a = []any{}
		}
		return a, nil
	default:
		return nil, errors.New("unexpected JSON delimiter")
	}
}
