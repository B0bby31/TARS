// Package agui holds the AG-UI 1.0 wire types, generated from the vendored
// schema in docs/api/ag-ui/1.0, and a few helpers for building them.
package agui

import "encoding/json"

//go:generate go run ../../hack/typegen -root ../..

// ProtocolVersion is the AG-UI version this package speaks.
const ProtocolVersion = "1.0"

// Ptr returns a pointer to v, for optional scalar fields.
func Ptr[T any](v T) *T { return &v }

// Text encodes s as a JSON string, for the content fields that also accept
// a list of parts.
func Text(s string) json.RawMessage {
	b, _ := json.Marshal(s)
	return b
}

// TextOf returns the content as a string when it is a JSON string.
func TextOf(content json.RawMessage) (string, bool) {
	var s string
	if len(content) == 0 || content[0] != '"' || json.Unmarshal(content, &s) != nil {
		return "", false
	}
	return s, true
}
