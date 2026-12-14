package contract

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// DecodeObject strictly decodes a Brain Contract JSON file into v: the
// document must be exactly one JSON object (not null, an array or a scalar)
// with nothing after it, and unknown fields are rejected when disallowUnknown
// is set. Contract files are machine-written, so anything looser is a bug
// worth failing on rather than silently reading as zero values.
func DecodeObject(raw []byte, v any, disallowUnknown bool) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("must be a JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	if disallowUnknown {
		dec.DisallowUnknownFields()
	}
	if err := dec.Decode(v); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("unexpected data after the JSON object")
	}
	return nil
}
