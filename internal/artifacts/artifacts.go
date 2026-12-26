// Package artifacts lets a session keep files: Hands asks for a signed
// upload, sends the bytes straight to the object store and confirms; clients
// get signed downloads. No artifact byte passes through the orchestrator.
package artifacts

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/b0bby31/tars/internal/attach"
	"github.com/b0bby31/tars/internal/blob"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/store"
)

// Paths on the internal port.
const (
	BeginPath    = "/internal/artifacts"
	CompletePath = "/internal/artifacts/{artifactId}/complete"
)

// Engine is what the service needs of the engine.
type Engine interface {
	BeginArtifact(ctx context.Context, sessionID string, in engine.NewArtifact) (*store.Artifact, error)
	PendingArtifact(ctx context.Context, sessionID, artifactID string) (*store.Artifact, error)
	CompleteArtifact(ctx context.Context, sessionID, artifactID string) (*store.Artifact, error)
}

// Service signs uploads for sessions and downloads for clients.
type Service struct {
	Engine Engine
	Blobs  blob.Store
	// Caller names the session whose Hands sent a request on the internal
	// port, from the credential of its pod. An error refuses the request.
	Caller func(ctx context.Context, r *http.Request) (sessionID string, err error)
	// UploadTTL and DownloadTTL are how long signed URLs last.
	UploadTTL, DownloadTTL time.Duration
	Logger                 *slog.Logger
}

func (s *Service) log() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return slog.Default()
}

func ttl(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

// Begun is the answer to a request to begin an artifact.
type Begun struct {
	ArtifactID string      `json:"artifactId"`
	Upload     blob.Upload `json:"upload"`
}

// Completed is the answer to a confirmation.
type Completed struct {
	ArtifactID  string `json:"artifactId"`
	DownloadURL string `json:"downloadUrl"`
}

// Register adds the service's endpoints to the internal port's mux.
func (s *Service) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST "+BeginPath, s.begin)
	mux.HandleFunc("POST "+CompletePath, s.complete)
}

// session authenticates the caller and writes the refusal if there is one.
func (s *Service) session(w http.ResponseWriter, r *http.Request) (string, bool) {
	id, err := s.Caller(r.Context(), r)
	if errors.Is(err, attach.ErrUnavailable) {
		// Not a refusal: who is asking could not be checked just now.
		s.log().Warn("artifact request could not be checked", "error", err)
		w.Header().Set("Retry-After", attach.RetryAfter)
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return "", false
	}
	if err != nil || id == "" {
		s.log().Warn("artifact request refused", "error", err)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return "", false
	}
	return id, true
}

func (s *Service) fail(w http.ResponseWriter, err error) {
	var e *engine.Error
	if errors.As(err, &e) {
		http.Error(w, e.Message, e.Status)
		return
	}
	s.log().Error("artifact request failed", "error", err)
	http.Error(w, "internal error", http.StatusInternalServerError)
}

func reply(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Service) begin(w http.ResponseWriter, r *http.Request) {
	sessionID, ok := s.session(w, r)
	if !ok {
		return
	}
	var in engine.NewArtifact
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<10))
	if err != nil || json.Unmarshal(body, &in) != nil {
		http.Error(w, "the request is not a JSON object of the expected shape", http.StatusBadRequest)
		return
	}
	// Signing is arithmetic on the configuration: a store that cannot sign
	// now could not after a slot was taken either, and the slot would stay
	// pending for good.
	if _, err := s.Blobs.PresignUpload(engine.ArtifactKey(sessionID, "probe"), strings.Repeat("0", 64), 0, ttl(s.UploadTTL, 15*time.Minute)); err != nil {
		s.fail(w, err)
		return
	}
	a, err := s.Engine.BeginArtifact(r.Context(), sessionID, in)
	if err != nil {
		s.fail(w, err)
		return
	}
	up, err := s.Blobs.PresignUpload(engine.ArtifactKey(sessionID, a.ID), a.SHA256, a.SizeBytes, ttl(s.UploadTTL, 15*time.Minute))
	if err != nil {
		s.fail(w, err)
		return
	}
	reply(w, Begun{ArtifactID: a.ID, Upload: up})
}

func (s *Service) complete(w http.ResponseWriter, r *http.Request) {
	sessionID, ok := s.session(w, r)
	if !ok {
		return
	}
	id := r.PathValue("artifactId")
	// The session is the caller's own: another session's artifact does not
	// exist as far as this one can tell.
	a, err := s.Engine.PendingArtifact(r.Context(), sessionID, id)
	if err != nil {
		s.fail(w, err)
		return
	}
	if a.Status != store.ArtifactReady {
		// Hands says it uploaded; the store says what is there.
		o, err := s.Blobs.Stat(r.Context(), engine.ArtifactKey(sessionID, id))
		switch {
		case errors.Is(err, blob.ErrNotFound):
			http.Error(w, "nothing has been uploaded for this artifact", http.StatusConflict)
			return
		case err != nil:
			s.fail(w, err)
			return
		case o.Size != a.SizeBytes:
			http.Error(w, fmt.Sprintf("the upload is %d bytes, not the %d announced", o.Size, a.SizeBytes), http.StatusConflict)
			return
		case o.SHA256 != "" && o.SHA256 != a.SHA256:
			// A store that holds a checksum holds the one it verified; a
			// store that reports none is trusted to have checked the upload.
			http.Error(w, "the upload does not have the SHA-256 announced", http.StatusConflict)
			return
		}
		if a, err = s.Engine.CompleteArtifact(r.Context(), sessionID, id); err != nil {
			s.fail(w, err)
			return
		}
	}
	reply(w, Completed{ArtifactID: a.ID, DownloadURL: engine.ArtifactView(a).DownloadURL})
}

// inline are the types a browser may show in place. Everything else is
// offered as a download, whatever type Hands claimed for it: an artifact is
// content from a sandbox and must not run in a client's origin.
var inline = map[string]bool{
	"image/png": true, "image/jpeg": true, "image/gif": true, "image/webp": true,
	"text/plain": true, "application/pdf": true, "video/mp4": true, "video/webm": true,
}

// Download signs a URL for one ready artifact.
func (s *Service) Download(a *store.Artifact) (url string, expiresAt time.Time, err error) {
	if a.Status != store.ArtifactReady {
		return "", time.Time{}, engine.NotFound("artifact", a.ID)
	}
	d := blob.Download{Name: a.Name, MimeType: a.MimeType, Inline: inline[strings.ToLower(a.MimeType)]}
	if !d.Inline && strings.HasPrefix(d.MimeType, "text/") {
		// Shown as text if a client insists on showing it.
		d.MimeType = "text/plain"
	}
	return s.Blobs.PresignDownload(engine.ArtifactKey(a.SessionID, a.ID), d, ttl(s.DownloadTTL, 5*time.Minute))
}
