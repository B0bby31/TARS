// Package blob is the object store artifacts live in. The orchestrator never
// holds an artifact's bytes: it signs URLs with which Hands uploads and
// clients download, and asks the store how large an object turned out.
package blob

import (
	"context"
	"errors"
	"time"
)

// ErrNotFound means the store has no such object.
var ErrNotFound = errors.New("blob: no such object")

// Upload is a signed request that stores one object.
type Upload struct {
	Method string `json:"method"`
	URL    string `json:"url"`
	// Headers must be sent as given; they are part of what was signed.
	// Content-Length is among them: the body must be exactly that long.
	Headers   map[string]string `json:"headers,omitempty"`
	ExpiresAt time.Time         `json:"expiresAt"`
}

// Download says how a signed download presents itself.
type Download struct {
	// Name is the file name offered to whoever saves it.
	Name     string
	MimeType string
	// Inline lets a browser show the object instead of saving it.
	Inline bool
}

// Store signs requests for one bucket.
type Store interface {
	// PresignUpload signs a request that stores key, good until ttl has
	// passed, and only for content of the given length and SHA-256 (hex).
	PresignUpload(key, sha256Hex string, size int64, ttl time.Duration) (Upload, error)
	// PresignDownload signs a URL that reads key, for clients.
	PresignDownload(key string, d Download, ttl time.Duration) (url string, expiresAt time.Time, err error)
	// Stat describes a stored object, or returns ErrNotFound.
	Stat(ctx context.Context, key string) (Object, error)
}

// Object is what the store says about a stored object.
type Object struct {
	Size int64
	// SHA256 (hex) is the checksum the store holds for the content. It is
	// empty when the store reports none.
	SHA256 string
}
