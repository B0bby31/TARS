// Package httpapi serves the v1 REST and SSE API over the session engine,
// with the conventions of api-spec.md §2: authentication, the error
// envelope, pagination and content negotiation.
package httpapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/stream"
	"github.com/b0bby31/tars/pkg/api"
)

const (
	defaultLimit = 50
	maxLimit     = 200
	// maxBody bounds a request body.
	maxBody = 16 << 20
)

// Server is the public API of one replica.
type Server struct {
	Engine *engine.Engine
	// Token is the bearer token every request must carry.
	Token string
	// Backend and Version are reported by GET /v1/capabilities.
	Backend string
	Version string
	Stream  stream.Options
	// Logs, when set, reads a session's sandbox logs; tail limits them to
	// the last lines and follow keeps reading.
	Logs func(ctx context.Context, sessionID string, tail *int64, follow bool) (io.ReadCloser, error)
	// Mint signs a viewer token for an active view and says where to
	// connect with it. It is set when live views are on.
	Mint func(ctx context.Context, sess *store.Session, v *store.View) (api.LiveViewToken, error)
	// Download signs a short-lived URL for an artifact's bytes. It is set
	// when the artifacts capability is on.
	Download func(a *store.Artifact) (url string, expiresAt time.Time, err error)
	// Harnesses handles /v1/harnesses* when the harnesses capability is on.
	Harnesses HarnessService
	// Control, when set, is served at ControlPath beside the API: the
	// control-plane MCP server.
	Control     http.Handler
	ControlPath string
	Logger      *slog.Logger
}

// HarnessService implements the operations behind /v1/harnesses*.
type HarnessService interface {
	List(ctx context.Context) (api.HarnessList, error)
	Login(ctx context.Context, harnessName string, req api.HarnessLoginRequest) (status int, resp api.HarnessLoginResponse, err error)
	CompleteLogin(ctx context.Context, harnessName, loginID string, req api.HarnessLoginCompleteRequest) (api.HarnessLoginResponse, error)
	Logout(ctx context.Context, harnessName string) error
	RefreshModels(ctx context.Context, harnessName string) (api.Harness, error)
}

func (s *Server) store() store.Store { return s.Engine.Store() }

func (s *Server) log() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return slog.Default()
}

// Handler returns the API's routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	route := func(pattern string, h func(http.ResponseWriter, *http.Request) error) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			if err := h(w, r); err != nil {
				s.writeError(w, r, err)
			}
		})
	}
	caps := s.Engine.Capabilities()
	gated := func(on bool, what string, h func(http.ResponseWriter, *http.Request) error) func(http.ResponseWriter, *http.Request) error {
		return func(w http.ResponseWriter, r *http.Request) error {
			// A disabled feature answers 501 whatever it is asked about.
			if !on {
				return engine.Errorf(http.StatusNotImplemented, api.CodeCapabilityUnsupported, "%s is not supported by this backend", what)
			}
			return h(w, r)
		}
	}
	route("GET /v1/capabilities", s.getCapabilities)
	route("GET /v1/profiles", s.listProfiles)
	harnessesOn := caps.Harnesses && s.Harnesses != nil
	route("GET /v1/harnesses", gated(harnessesOn, "harnesses", s.listHarnesses))
	route("POST /v1/harnesses/{harness}/login", gated(harnessesOn, "harnesses", s.loginHarness))
	route("POST /v1/harnesses/{harness}/login/{loginId}/complete", gated(harnessesOn, "harnesses", s.completeHarnessLogin))
	route("DELETE /v1/harnesses/{harness}/auth", gated(harnessesOn, "harnesses", s.logoutHarness))
	route("POST /v1/harnesses/{harness}/models/refresh", gated(harnessesOn, "harnesses", s.refreshHarnessModels))
	route("GET /v1/workspaces", gated(caps.Workspaces, "workspaces", s.listWorkspaces))
	route("GET /v1/interrupts", gated(caps.Interrupts, "interrupts", s.listInterrupts))
	route("GET /v1/events", s.fleetEvents)

	route("GET /v1/sessions", s.listSessions)
	route("POST /v1/sessions", s.postSession)
	route("GET /v1/sessions/{sessionId}", s.getSession)
	route("GET /v1/sessions/{sessionId}/tree", gated(caps.SessionTrees, "sessionTrees", s.getTree))
	route("GET /v1/sessions/{sessionId}/messages", s.getMessages)
	route("GET /v1/sessions/{sessionId}/runs", s.listRuns)
	route("GET /v1/sessions/{sessionId}/runs/{runId}", s.getRun)
	route("POST /v1/sessions/{sessionId}/cancel", s.postCancel)
	route("POST /v1/sessions/{sessionId}/close", s.postClose)
	route("GET /v1/sessions/{sessionId}/events", s.sessionEvents)
	route("GET /v1/sessions/{sessionId}/logs", s.getLogs)

	views := len(caps.LiveViews) > 0 && s.Mint != nil
	route("GET /v1/sessions/{sessionId}/views", gated(views, "liveViews", s.listViews))
	route("POST /v1/sessions/{sessionId}/views/{viewId}/token", gated(views, "liveViews", s.mintViewToken))
	artifacts := caps.Artifacts && s.Download != nil
	route("GET /v1/sessions/{sessionId}/artifacts", gated(artifacts, "artifacts", s.listArtifacts))
	route("GET /v1/sessions/{sessionId}/artifacts/{artifactId}", gated(artifacts, "artifacts", s.getArtifact))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if p := recover(); p != nil && p != http.ErrAbortHandler {
				s.log().Error("panic in handler", "path", r.URL.Path, "panic", p)
				s.writeError(w, r, errors.New("panic"))
			}
		}()
		if s.Control != nil && r.URL.Path == s.ControlPath {
			// The control plane authenticates its callers itself: they are
			// sessions, not API clients.
			s.Control.ServeHTTP(w, r)
			return
		}
		if !strings.HasPrefix(r.URL.Path, "/v1/") {
			s.writeError(w, r, engine.Errorf(http.StatusNotFound, api.CodeNotFound, "no such route"))
			return
		}
		if !s.authenticated(r) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="tars"`)
			s.writeError(w, r, engine.Errorf(http.StatusUnauthorized, api.CodeUnauthenticated, "a valid bearer token is required"))
			return
		}
		if _, pattern := mux.Handler(r); pattern == "" {
			s.writeError(w, r, engine.Errorf(http.StatusNotFound, api.CodeNotFound, "no such route: %s %s", r.Method, r.URL.Path))
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (s *Server) authenticated(r *http.Request) bool {
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || s.Token == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(strings.TrimSpace(token)), []byte(s.Token)) == 1
}

// principal names the caller. With one shared token there is only one.
func (s *Server) principal(*http.Request) string { return "" }

func writeJSON(w http.ResponseWriter, status int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// writeError sends the error envelope.
func (s *Server) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var e *engine.Error
	switch {
	case errors.As(err, &e):
	case errors.Is(err, store.ErrInvalidCursor):
		e = engine.Errorf(http.StatusUnprocessableEntity, api.CodeInvalidInput, "cursor is not valid")
	case errors.Is(err, store.ErrNotFound):
		e = engine.Errorf(http.StatusNotFound, api.CodeNotFound, "not found")
	default:
		if r.Context().Err() != nil {
			return // the client has gone
		}
		s.log().Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
		e = engine.Errorf(http.StatusInternalServerError, api.CodeInternalError, "an unexpected error occurred")
	}
	writeJSON(w, e.Status, api.ErrorEnvelope{Error: api.ErrorEnvelopeError{Code: e.Code, Message: e.Message, Details: e.Details}})
}

func invalid(format string, args ...any) error {
	return engine.Errorf(http.StatusUnprocessableEntity, api.CodeInvalidInput, format, args...)
}

// page reads limit and cursor.
func page(r *http.Request) (store.Page, error) {
	p := store.Page{Limit: defaultLimit, Cursor: r.URL.Query().Get("cursor")}
	if raw := r.URL.Query().Get("limit"); raw != "" || r.URL.Query().Has("limit") {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			return p, invalid("limit must be a positive integer")
		}
		p.Limit = min(n, maxLimit)
	}
	return p, nil
}

// boolParam reads a boolean query parameter.
func boolParam(r *http.Request, name string, def bool) (bool, error) {
	if !r.URL.Query().Has(name) {
		return def, nil
	}
	switch r.URL.Query().Get(name) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	return def, invalid("%s must be true or false", name)
}

// cursorParam reads the stream cursor from afterSeq or Last-Event-ID. given
// is false when the request carries neither.
func cursorParam(r *http.Request) (seq int64, given bool, err error) {
	raw, name := r.Header.Get("Last-Event-ID"), "Last-Event-ID"
	if r.URL.Query().Has("afterSeq") {
		raw, name = r.URL.Query().Get("afterSeq"), "afterSeq"
	} else if raw == "" {
		return 0, false, nil
	}
	seq, perr := strconv.ParseInt(raw, 10, 64)
	if perr != nil || seq < 0 {
		return 0, false, invalid("%s must be a non-negative integer", name)
	}
	return seq, true, nil
}

// accepts reports whether the request asks for a media type by name, and
// wants it at least as much as otherwise, the type it gets when it names
// none. A type weighted q=0 is refused, not asked for. otherwise may be
// empty, when asking is enough.
func accepts(r *http.Request, mediaType, otherwise string) bool {
	want := quality(r, mediaType, false)
	return want > 0 && (otherwise == "" || want >= quality(r, otherwise, true))
}

// quality is the weight the request's Accept header gives a media type, 0
// when it does not accept it. Ranges such as */* count only with ranges; the
// most specific entry that matches decides (RFC 9110 §12.5.1).
func quality(r *http.Request, mediaType string, ranges bool) float64 {
	major, _, _ := strings.Cut(mediaType, "/")
	best, weight := 0, 0.0
	for _, part := range strings.Split(r.Header.Get("Accept"), ",") {
		t, params, err := mime.ParseMediaType(strings.TrimSpace(part))
		if err != nil {
			continue
		}
		specificity := 0
		switch {
		case t == mediaType:
			specificity = 3
		case ranges && t == major+"/*":
			specificity = 2
		case ranges && t == "*/*":
			specificity = 1
		}
		if specificity <= best {
			continue
		}
		q := 1.0
		if raw, ok := params["q"]; ok {
			if q, err = strconv.ParseFloat(raw, 64); err != nil || q < 0 || q > 1 {
				continue
			}
		}
		best, weight = specificity, q
	}
	return weight
}

// readBody reads a bounded request body.
func readBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return nil, invalid("the request body is larger than %d bytes", maxBody)
		}
		return nil, engine.Errorf(http.StatusBadRequest, api.CodeInvalidInput, "the request body could not be read")
	}
	return body, nil
}

func cursorExpired(pruned int64) error {
	e := engine.Errorf(http.StatusGone, api.CodeCursorExpired, "the cursor is older than the earliest retained event; reconnect without one")
	e.Details = map[string]any{"prunedThroughSeq": pruned}
	return e
}
