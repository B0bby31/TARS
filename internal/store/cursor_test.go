package store

import (
	"encoding/base64"
	"errors"
	"testing"
	"time"
)

// TestCursorsMustBeWhole: only what the encoders make decodes. "{}" and
// other JSON that leaves a field out is not the zero position.
func TestCursorsMustBeWhole(t *testing.T) {
	at := time.Unix(1700000000, 5).UTC()
	if got, id, ok, err := DecodeTimeCursor(EncodeTimeCursor(at, "s1")); err != nil || !ok || !got.Equal(at) || id != "s1" {
		t.Fatalf("time cursor round trip: %v %q %v %v", got, id, ok, err)
	}
	if n, err := DecodeOrdinalCursor(EncodeOrdinalCursor(7)); err != nil || n != 7 {
		t.Fatalf("ordinal cursor round trip: %d %v", n, err)
	}
	if _, _, ok, err := DecodeTimeCursor(""); ok || err != nil {
		t.Fatalf("empty time cursor: %v %v", ok, err)
	}
	if n, err := DecodeOrdinalCursor(""); n != 0 || err != nil {
		t.Fatalf("empty ordinal cursor: %d %v", n, err)
	}
	for _, raw := range []string{`{}`, `null`, `[]`, `{"t":1}`, `{"id":"s"}`, `{"t":1,"id":""}`, `{"t":null,"id":"s"}`, `{"n":null}`, `{"n":-1}`, `{"x":1}`} {
		cursor := base64.RawURLEncoding.EncodeToString([]byte(raw))
		if _, _, _, err := DecodeTimeCursor(cursor); !errors.Is(err, ErrInvalidCursor) {
			t.Errorf("time cursor %s: %v", raw, err)
		}
		if _, err := DecodeOrdinalCursor(cursor); !errors.Is(err, ErrInvalidCursor) {
			t.Errorf("ordinal cursor %s: %v", raw, err)
		}
	}
}
