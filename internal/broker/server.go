package broker

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/b0bby31/tars/internal/harness"
)

const maxRequestBodyBytes = 2 << 20

// ServerConfig configures the internal broker HTTP server.
type ServerConfig struct {
	Token  string
	Probe  ProbeConfig
	OAuth  *OAuthManager
	Logger *slog.Logger
}

// Server exposes tars-harness-broker's internal HTTP API.
type Server struct {
	cfg ServerConfig
	mux *http.ServeMux
	log *slog.Logger
}

// NewServer constructs a Server with Bearer-authenticated /internal/* routes
// and an unauthenticated GET /healthz probe.
func NewServer(cfg ServerConfig) (*Server, error) {
	if strings.TrimSpace(cfg.Token) == "" {
		return nil, errors.New("broker token must not be empty")
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	s := &Server{
		cfg: cfg,
		mux: http.NewServeMux(),
		log: log,
	}
	s.mux.HandleFunc("GET "+PathHealthz, s.handleHealthz)
	s.mux.HandleFunc("POST "+PathValidate, s.requireAuth(s.handleValidate))
	s.mux.HandleFunc("POST "+PathLoginStart, s.requireAuth(s.handleLoginStart))
	s.mux.HandleFunc("POST "+PathLoginComplete, s.requireAuth(s.handleLoginComplete))
	s.mux.HandleFunc("POST "+PathModels, s.requireAuth(s.handleModels))
	return s, nil
}

// ServeHTTP satisfies http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

// Close releases all pending OAuth login sessions and temporary directories.
func (s *Server) Close() {
	if s.cfg.OAuth != nil {
		s.cfg.OAuth.Close()
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) requireAuth(next http.HandlerFunc) http.HandlerFunc {
	expected := []byte("Bearer " + s.cfg.Token)
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		got := []byte(r.Header.Get("Authorization"))
		if subtle.ConstantTimeCompare(got, expected) != 1 {
			writeJSON(w, http.StatusUnauthorized, ErrorResponse{
				Code:    "UNAUTHENTICATED",
				Message: "invalid or missing bearer token",
			})
			return
		}
		next(w, r)
	}
}

func (s *Server) handleValidate(w http.ResponseWriter, r *http.Request) {
	var req ValidateRequest
	if err := decodeJSON(w, r, &req); err != nil {
		s.writeError(w, err)
		return
	}
	if !harness.Supported(req.Harness) {
		s.writeError(w, ErrUnsupportedHarness)
		return
	}
	cred := req.Credential
	if cred == nil {
		var err error
		cred, err = BuildDirectCredential(req.Harness, req.APIKey, req.Token)
		if err != nil {
			s.writeError(w, err)
			return
		}
	}
	models, defaultModel, err := ProbeModels(r.Context(), req.Harness, cred, s.cfg.Probe)
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ValidateResponse{
		Valid:        true,
		Credential:   cred,
		Models:       models,
		DefaultModel: defaultModel,
	})
}

func (s *Server) handleLoginStart(w http.ResponseWriter, r *http.Request) {
	var req LoginStartRequest
	if err := decodeJSON(w, r, &req); err != nil {
		s.writeError(w, err)
		return
	}
	if !harness.Supported(req.Harness) {
		s.writeError(w, ErrUnsupportedHarness)
		return
	}
	if s.cfg.OAuth == nil {
		s.writeError(w, ErrUnsupportedHarness)
		return
	}
	resp, err := s.cfg.OAuth.Start(r.Context(), req.Harness, req.RedirectURI)
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleLoginComplete(w http.ResponseWriter, r *http.Request) {
	loginID := r.PathValue("loginId")
	var req LoginCompleteRequest
	if err := decodeJSON(w, r, &req); err != nil {
		s.writeError(w, err)
		return
	}
	if s.cfg.OAuth == nil {
		s.writeError(w, ErrLoginNotFound)
		return
	}
	harnessName, cred, err := s.cfg.OAuth.Complete(r.Context(), req.Harness, loginID, req.Code, req.CallbackURL)
	if err != nil {
		s.writeError(w, err)
		return
	}
	models, defaultModel, err := ProbeModels(r.Context(), harnessName, cred, s.cfg.Probe)
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, LoginCompleteResponse{
		Credential:   cred,
		Models:       models,
		DefaultModel: defaultModel,
	})
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	var req ModelsRequest
	if err := decodeJSON(w, r, &req); err != nil {
		s.writeError(w, err)
		return
	}
	if !harness.Supported(req.Harness) {
		s.writeError(w, ErrUnsupportedHarness)
		return
	}
	models, defaultModel, err := ProbeModels(r.Context(), req.Harness, req.Credential, s.cfg.Probe)
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ModelsResponse{
		Models:       models,
		DefaultModel: defaultModel,
	})
}

func (s *Server) writeError(w http.ResponseWriter, err error) {
	var (
		authErr *AuthError
		badReq  *BadRequestError
	)
	switch {
	case errors.Is(err, ErrUnsupportedHarness):
		writeJSON(w, http.StatusNotFound, ErrorResponse{Code: "NOT_FOUND", Message: "unsupported harness"})
	case errors.Is(err, ErrLoginNotFound):
		writeJSON(w, http.StatusNotFound, ErrorResponse{Code: "NOT_FOUND", Message: "login session not found"})
	case errors.Is(err, ErrLoginExpired):
		writeJSON(w, http.StatusGone, ErrorResponse{Code: "GONE", Message: "login session expired"})
	case errors.Is(err, ErrTooManyLogins):
		writeJSON(w, http.StatusTooManyRequests, ErrorResponse{Code: "RATE_LIMITED", Message: "too many pending login sessions"})
	case errors.As(err, &badReq):
		writeJSON(w, http.StatusUnprocessableEntity, ErrorResponse{Code: "INVALID_REQUEST", Message: badReq.Message})
	case errors.As(err, &authErr):
		writeJSON(w, http.StatusUnprocessableEntity, ErrorResponse{Code: "AUTH_FAILED", Message: authErr.Error()})
	default:
		s.log.Error("broker request failed", "err", err)
		writeJSON(w, http.StatusInternalServerError, ErrorResponse{Code: "INTERNAL", Message: "internal error"})
	}
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return &BadRequestError{Message: "invalid JSON body"}
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return &BadRequestError{Message: "unexpected trailing data in JSON body"}
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
