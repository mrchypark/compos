package kernel

import (
	"bytes"
	"encoding/json"
)

// decodeJSON keeps numeric tokens intact in dynamic JSON values.
func decodeJSON(raw []byte, dst any) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	return d.Decode(dst)
}
