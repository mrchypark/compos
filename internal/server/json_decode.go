package server

import (
	"bytes"
	"encoding/json"
)

func decodeNumberJSON(raw []byte, dst any) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	return d.Decode(dst)
}
