package engine

import (
	"context"
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"path"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/b0bby31/tars/internal/ids"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/api"
)

// Defaults for artifacts.
const (
	DefaultMaxArtifactBytes   = 1 << 30
	DefaultMaxArtifacts       = 200
	maxArtifactName           = 255
	defaultArtifactMimeType   = "application/octet-stream"
	artifactNameIsNotAPathMsg = "name must be a file name, not a path"
	// pendingArtifactTTL is how long an upload that was begun may take to
	// be confirmed. It is well beyond how long an upload URL lasts.
	pendingArtifactTTL = time.Hour
)

// NewArtifact is what a session's Hands says about a file it wants to keep.
type NewArtifact struct {
	Name      string `json:"name"`
	MimeType  string `json:"mimeType,omitempty"`
	SizeBytes int64  `json:"sizeBytes"`
	SHA256    string `json:"sha256"`
}

// check validates what Hands sent. Hands is not trusted: the name ends up
// in clients' file dialogs and the type in their browsers.
func (a *NewArtifact) check(maxBytes int64) error {
	a.Name = strings.TrimSpace(a.Name)
	switch {
	case a.Name == "" || len(a.Name) > maxArtifactName || !utf8.ValidString(a.Name):
		return invalid("name must be 1 to %d bytes of UTF-8", maxArtifactName)
	case a.Name == "." || a.Name == ".." || strings.ContainsAny(a.Name, `/\`) || path.Base(a.Name) != a.Name:
		return invalid(artifactNameIsNotAPathMsg)
	case strings.IndexFunc(a.Name, unicode.IsControl) >= 0:
		return invalid("name must not contain control characters")
	case a.SizeBytes < 0:
		return invalid("sizeBytes must not be negative")
	case a.SizeBytes > maxBytes:
		return Errorf(http.StatusRequestEntityTooLarge, api.CodeInvalidInput, "The artifact is %d bytes; the limit is %d.", a.SizeBytes, maxBytes)
	case len(a.SHA256) != 64 || strings.Trim(a.SHA256, "0123456789abcdef") != "":
		return invalid("sha256 must be 64 lower-case hex digits")
	}
	if a.MimeType == "" {
		a.MimeType = defaultArtifactMimeType
	}
	t, _, err := mime.ParseMediaType(a.MimeType)
	if err != nil || !strings.Contains(t, "/") {
		return invalid("mimeType is not a media type")
	}
	a.MimeType = t
	return nil
}

// ArtifactKey is where an artifact's bytes are in the object store.
func ArtifactKey(sessionID, artifactID string) string {
	return "sessions/" + sessionID + "/" + artifactID
}

// BeginArtifact records that a session is about to upload a file. The
// artifact is not shown to anyone until CompleteArtifact.
func (e *Engine) BeginArtifact(ctx context.Context, sessionID string, in NewArtifact) (*store.Artifact, error) {
	maxBytes, maxCount := e.cfg.MaxArtifactBytes, e.cfg.MaxArtifacts
	if err := in.check(maxBytes); err != nil {
		return nil, err
	}
	var out *store.Artifact
	err := e.update(ctx, sessionID, func(t *txn) error {
		switch {
		case t.s == nil:
			return NotFound("session", sessionID)
		case !store.HoldsCompute(t.s.Status):
			return conflict(api.CodeSessionClosed, "Session %q is %s.", sessionID, t.s.Status)
		}
		all, err := t.tx.Artifacts()
		if err != nil {
			return err
		}
		// An upload that was begun and never confirmed stops counting once
		// its time is up, or failed uploads would use the session's count up.
		held := 0
		for _, a := range all {
			if a.Status == store.ArtifactReady || t.now.Sub(a.CreatedAt) < pendingArtifactTTL {
				held++
			}
		}
		if held >= maxCount {
			return Errorf(http.StatusTooManyRequests, api.CodeConcurrencyLimit, "The session already has %d artifacts; the limit is %d.", held, maxCount)
		}
		out = &store.Artifact{
			ID: ids.New("art"), SessionID: sessionID, RunID: t.s.ActiveRunID, Name: in.Name, MimeType: in.MimeType,
			SizeBytes: in.SizeBytes, SHA256: in.SHA256, Status: store.ArtifactPending, CreatedAt: t.now,
		}
		t.tx.PutArtifact(out)
		return nil
	})
	return out, err
}

// PendingArtifact returns an artifact a session began, for whoever checks
// its upload.
func (e *Engine) PendingArtifact(ctx context.Context, sessionID, artifactID string) (*store.Artifact, error) {
	a, err := e.store.GetArtifact(ctx, sessionID, artifactID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, NotFound("artifact", artifactID)
	}
	return a, err
}

// CompleteArtifact makes an uploaded artifact visible and announces it.
// Doing so again changes nothing.
func (e *Engine) CompleteArtifact(ctx context.Context, sessionID, artifactID string) (*store.Artifact, error) {
	var out *store.Artifact
	err := e.update(ctx, sessionID, func(t *txn) error {
		if t.s == nil {
			return NotFound("session", sessionID)
		}
		all, err := t.tx.Artifacts()
		if err != nil {
			return err
		}
		out = nil
		for _, a := range all {
			if a.ID == artifactID {
				out = a
			}
		}
		if out == nil {
			return NotFound("artifact", artifactID)
		}
		switch {
		case out.Status == store.ArtifactReady:
			return nil
		case !store.HoldsCompute(t.s.Status):
			// What its sandbox was still uploading when the session ended
			// is not announced after the end.
			return conflict(api.CodeSessionClosed, "Session %q is %s.", sessionID, t.s.Status)
		case t.now.Sub(out.CreatedAt) >= pendingArtifactTTL:
			// It stopped counting towards the session's limit.
			return NotFound("artifact", artifactID)
		}
		out.Status = store.ArtifactReady
		t.tx.PutArtifact(out)
		ev := api.ArtifactCreatedEvent{
			Type: api.FleetArtifactCreated, SessionID: sessionID, Timestamp: rfc3339(t.now),
			RunID: out.RunID, ArtifactID: out.ID, Name: out.Name, MimeType: out.MimeType,
		}
		t.tx.AppendFleet(api.FleetArtifactCreated, func(seq int64) json.RawMessage {
			ev.Seq = seq
			raw, _ := json.Marshal(ev)
			return raw
		})
		return nil
	})
	return out, err
}

// ArtifactView is an artifact as the API shows it.
func ArtifactView(a *store.Artifact) api.Artifact {
	return api.Artifact{
		ArtifactID: a.ID, SessionID: a.SessionID, RunID: a.RunID, Name: a.Name, MimeType: a.MimeType,
		SizeBytes: a.SizeBytes, SHA256: a.SHA256, CreatedAt: rfc3339(a.CreatedAt),
		DownloadURL: "/v1/sessions/" + a.SessionID + "/artifacts/" + a.ID,
	}
}
