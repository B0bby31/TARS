// Package broker implements the internal tars-harness-broker HTTP service,
// client, ACP model prober, and two-step headless OAuth login manager.
// It deliberately imports no Kubernetes, PostgreSQL, or store packages.
package broker

import (
	"errors"
	"fmt"
	"time"

	"github.com/b0bby31/tars/internal/harness"
	"github.com/b0bby31/tars/pkg/api"
)

// HTTP endpoint paths served by tars-harness-broker.
const (
	PathHealthz       = "/healthz"
	PathValidate      = "/internal/validate"
	PathLoginStart    = "/internal/login/start"
	PathLoginComplete = "/internal/login/{loginId}/complete"
	PathModels        = "/internal/models"
)

// Sentinel errors mapped to HTTP status codes by Server.
var (
	ErrUnsupportedHarness = errors.New("unsupported harness")
	ErrLoginNotFound      = errors.New("login session not found")
	ErrLoginExpired       = errors.New("login session expired")
	ErrTooManyLogins      = errors.New("too many pending login sessions")
)

// AuthError indicates that provider credentials were rejected or failed ACP
// model discovery. Messages must never contain raw secret material.
type AuthError struct {
	Message string
	Err     error
}

func (e *AuthError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return "authentication failed"
}

func (e *AuthError) Unwrap() error { return e.Err }

// BadRequestError indicates malformed or incomplete client input.
type BadRequestError struct {
	Message string
}

func (e *BadRequestError) Error() string { return e.Message }

// ErrorResponse is the JSON error payload returned on non-2xx /internal/* responses.
type ErrorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// APIError is returned by Client when the broker responds with a non-2xx status.
type APIError struct {
	StatusCode int
	Code       string
	Message    string
}

func (e *APIError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("broker HTTP %d (%s): %s", e.StatusCode, e.Code, e.Message)
	}
	return fmt.Sprintf("broker HTTP %d", e.StatusCode)
}

// ValidateRequest validates either direct API-key/token input or an already
// constructed Credential by running an ephemeral ACP model probe.
type ValidateRequest struct {
	Harness    string              `json:"harness"`
	APIKey     string              `json:"apiKey,omitempty"`
	Token      string              `json:"token,omitempty"`
	Credential *harness.Credential `json:"credential,omitempty"`
}

// ValidateResponse returns the normalized Credential and discovered models.
type ValidateResponse struct {
	Valid        bool                `json:"valid"`
	Credential   *harness.Credential `json:"credential,omitempty"`
	Models       []api.HarnessModel  `json:"models"`
	DefaultModel string              `json:"defaultModel,omitempty"`
}

// LoginStartRequest begins an interactive headless OAuth login session.
type LoginStartRequest struct {
	Harness     string `json:"harness"`
	RedirectURI string `json:"redirectUri,omitempty"`
}

// LoginStartResponse returns the pending login session handle and auth URL.
type LoginStartResponse struct {
	LoginID      string    `json:"loginId"`
	AuthURL      string    `json:"authUrl"`
	ExpiresAt    time.Time `json:"expiresAt"`
	Instructions string    `json:"instructions,omitempty"`
}

// LoginCompleteRequest finishes a pending interactive OAuth login session.
type LoginCompleteRequest struct {
	Harness     string `json:"harness,omitempty"`
	Code        string `json:"code,omitempty"`
	CallbackURL string `json:"callbackUrl,omitempty"`
}

// LoginCompleteResponse returns the minted Credential and discovered models.
type LoginCompleteResponse struct {
	Credential   *harness.Credential `json:"credential"`
	Models       []api.HarnessModel  `json:"models"`
	DefaultModel string              `json:"defaultModel,omitempty"`
}

// ModelsRequest discovers models for a harness using the provided Credential.
type ModelsRequest struct {
	Harness    string              `json:"harness"`
	Credential *harness.Credential `json:"credential"`
}

// ModelsResponse returns the discovered models and default model ID.
type ModelsResponse struct {
	Models       []api.HarnessModel `json:"models"`
	DefaultModel string             `json:"defaultModel,omitempty"`
}
