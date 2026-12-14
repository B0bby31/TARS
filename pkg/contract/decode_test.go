package contract

import "testing"

func TestDecodeObject(t *testing.T) {
	var caps Capabilities
	if err := DecodeObject([]byte(" {\"disableLocalTools\": true}\n"), &caps, true); err != nil || !caps.DisableLocalTools {
		t.Fatalf("valid object: %+v, %v", caps, err)
	}
	for name, raw := range map[string]string{
		"null":           `null`,
		"empty":          ``,
		"array":          `[]`,
		"scalar":         `true`,
		"trailing token": `{"disableLocalTools": true} {}`,
		"trailing junk":  `{"disableLocalTools": true} x`,
		"unknown field":  `{"allowEverything": true}`,
		"truncated":      `{"disableLocalTools": `,
	} {
		var c Capabilities
		if err := DecodeObject([]byte(raw), &c, true); err == nil {
			t.Errorf("%s: accepted %q", name, raw)
		}
	}
	// Unknown fields are allowed when not disallowed (e.g. JSON Schema keywords).
	var m map[string]any
	if err := DecodeObject([]byte(`{"x-anything": 1}`), &m, false); err != nil {
		t.Fatalf("lenient decode: %v", err)
	}
}
