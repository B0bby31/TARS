// Package harnesses orchestrates harness authentication, credential storage
// (via internal/harnesscreds), broker calls (via internal/broker), and
// dynamic model catalog persistence (via internal/store).
package harnesses

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/b0bby31/tars/internal/broker"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/harness"
	"github.com/b0bby31/tars/internal/harnesscreds"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/api"
)

// CodeLoginExpired is returned when completing an expired OAuth login session.
const CodeLoginExpired = "LOGIN_EXPIRED"

// BrokerClient is the subset of *broker.Client used by Service.
type BrokerClient interface {
	Validate(ctx context.Context, req broker.ValidateRequest) (*broker.ValidateResponse, error)
	StartLogin(ctx context.Context, req broker.LoginStartRequest) (*broker.LoginStartResponse, error)
	CompleteLogin(ctx context.Context, loginID string, req broker.LoginCompleteRequest) (*broker.LoginCompleteResponse, error)
	ProbeModels(ctx context.Context, req broker.ModelsRequest) (*broker.ModelsResponse, error)
}

// Service coordinates harness login, logout, and dynamic model discovery.
type Service struct {
	Store  store.Store
	Creds  harnesscreds.Store
	Broker BrokerClient
	Now    func() time.Time
	Logger *slog.Logger
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

func (s *Service) log() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return slog.Default()
}

type metadata struct {
	displayName string
	authMethods []api.HarnessAuthMethod
}

func metadataFor(name string) metadata {
	switch name {
	case harness.NameClaude:
		return metadata{
			displayName: "Claude Code",
			authMethods: []api.HarnessAuthMethod{api.HarnessAuthMethodApiKey, api.HarnessAuthMethodOauth},
		}
	case harness.NameAgy:
		return metadata{
			displayName: "Antigravity (agy)",
			authMethods: []api.HarnessAuthMethod{api.HarnessAuthMethodApiKey, api.HarnessAuthMethodOauth},
		}
	default:
		return metadata{
			displayName: name,
			authMethods: []api.HarnessAuthMethod{},
		}
	}
}

// View converts a harness name and optional catalog record into its API shape.
func View(name string, rec *store.HarnessRecord) api.Harness {
	meta := metadataFor(name)
	out := api.Harness{
		Harness:     name,
		DisplayName: meta.displayName,
		Status:      api.HarnessAuthStatusUnauthenticated,
		AuthMethods: append([]api.HarnessAuthMethod(nil), meta.authMethods...),
		Models:      []api.HarnessModel{},
	}
	if rec == nil {
		return out
	}
	if rec.DisplayName != "" {
		out.DisplayName = rec.DisplayName
	}
	if rec.Status != "" {
		out.Status = rec.Status
	}
	if len(rec.AuthMethods) > 0 {
		out.AuthMethods = append([]api.HarnessAuthMethod(nil), rec.AuthMethods...)
	}
	if rec.DefaultModel != "" {
		dm := rec.DefaultModel
		out.DefaultModel = &dm
	}
	if len(rec.Models) > 0 {
		out.Models = append([]api.HarnessModel(nil), rec.Models...)
	}
	if rec.ModelsRefreshedAt != nil {
		ts := rec.ModelsRefreshedAt.UTC().Format(time.RFC3339)
		out.ModelsRefreshedAt = &ts
	}
	if rec.ErrorMessage != "" {
		msg := rec.ErrorMessage
		out.ErrorMessage = &msg
	}
	return out
}

// List returns every supported harness merged with its catalog row.
func (s *Service) List(ctx context.Context) (api.HarnessList, error) {
	records, err := s.Store.ListHarnesses(ctx)
	if err != nil {
		return api.HarnessList{}, err
	}
	byName := make(map[string]*store.HarnessRecord, len(records))
	for _, r := range records {
		byName[r.Harness] = r
	}
	names := harness.SupportedNames()
	items := make([]api.Harness, 0, len(names))
	for _, name := range names {
		items = append(items, View(name, byName[name]))
	}
	return api.HarnessList{Items: items}, nil
}

// Login validates direct credentials (returning 200) or starts a two-step
// interactive OAuth flow (returning 202).
func (s *Service) Login(ctx context.Context, harnessName string, req api.HarnessLoginRequest) (int, api.HarnessLoginResponse, error) {
	if !harness.Supported(harnessName) {
		return 0, api.HarnessLoginResponse{}, engine.NotFound("harness", harnessName)
	}
	switch req.Method {
	case api.HarnessAuthMethodApiKey:
		apiKey := strings.TrimSpace(req.APIKey)
		token := strings.TrimSpace(req.Token)
		if apiKey == "" && token == "" {
			return 0, api.HarnessLoginResponse{}, engine.Errorf(http.StatusUnprocessableEntity, api.CodeInvalidInput, "apiKey or token is required for api_key login")
		}
		resp, err := s.validateAndPersist(ctx, harnessName, apiKey, token)
		if err != nil {
			return 0, api.HarnessLoginResponse{}, err
		}
		return http.StatusOK, resp, nil

	case api.HarnessAuthMethodOauth:
		if token := strings.TrimSpace(req.Token); token != "" {
			resp, err := s.validateAndPersist(ctx, harnessName, "", token)
			if err != nil {
				return 0, api.HarnessLoginResponse{}, err
			}
			return http.StatusOK, resp, nil
		}
		started, err := s.Broker.StartLogin(ctx, broker.LoginStartRequest{
			Harness:     harnessName,
			RedirectURI: strings.TrimSpace(req.RedirectUri),
		})
		if err != nil {
			return 0, api.HarnessLoginResponse{}, mapBrokerError(err)
		}
		exp := started.ExpiresAt.UTC().Format(time.RFC3339)
		return http.StatusAccepted, api.HarnessLoginResponse{
			Status:       api.HarnessLoginStatusPending,
			LoginID:      started.LoginID,
			AuthURL:      started.AuthURL,
			ExpiresAt:    &exp,
			Instructions: started.Instructions,
		}, nil

	default:
		return 0, api.HarnessLoginResponse{}, engine.Errorf(http.StatusUnprocessableEntity, api.CodeInvalidInput, "method must be \"api_key\" or \"oauth\"")
	}
}

func (s *Service) validateAndPersist(ctx context.Context, harnessName, apiKey, token string) (api.HarnessLoginResponse, error) {
	val, err := s.Broker.Validate(ctx, broker.ValidateRequest{
		Harness: harnessName,
		APIKey:  apiKey,
		Token:   token,
	})
	if err != nil {
		return api.HarnessLoginResponse{}, mapBrokerError(err)
	}
	if val.Credential == nil {
		return api.HarnessLoginResponse{}, engine.Errorf(http.StatusInternalServerError, api.CodeInternalError, "broker returned no credential")
	}
	view, err := s.persistAuth(ctx, harnessName, val.Credential, val.Models, val.DefaultModel)
	if err != nil {
		return api.HarnessLoginResponse{}, err
	}
	return api.HarnessLoginResponse{
		Status:  api.HarnessLoginStatusAuthenticated,
		Harness: &view,
	}, nil
}

// CompleteLogin finishes a pending two-step OAuth login session.
func (s *Service) CompleteLogin(ctx context.Context, harnessName, loginID string, req api.HarnessLoginCompleteRequest) (api.HarnessLoginResponse, error) {
	if !harness.Supported(harnessName) {
		return api.HarnessLoginResponse{}, engine.NotFound("harness", harnessName)
	}
	code := strings.TrimSpace(req.Code)
	callbackURL := strings.TrimSpace(req.CallbackURL)
	if code == "" && callbackURL == "" {
		return api.HarnessLoginResponse{}, engine.Errorf(http.StatusUnprocessableEntity, api.CodeInvalidInput, "code or callbackUrl is required")
	}
	done, err := s.Broker.CompleteLogin(ctx, loginID, broker.LoginCompleteRequest{
		Harness:     harnessName,
		Code:        code,
		CallbackURL: callbackURL,
	})
	if err != nil {
		return api.HarnessLoginResponse{}, mapBrokerError(err)
	}
	if done.Credential == nil {
		return api.HarnessLoginResponse{}, engine.Errorf(http.StatusInternalServerError, api.CodeInternalError, "broker returned no credential")
	}
	view, err := s.persistAuth(ctx, harnessName, done.Credential, done.Models, done.DefaultModel)
	if err != nil {
		return api.HarnessLoginResponse{}, err
	}
	return api.HarnessLoginResponse{
		Status:  api.HarnessLoginStatusAuthenticated,
		Harness: &view,
	}, nil
}

func (s *Service) persistAuth(ctx context.Context, harnessName string, cred *harness.Credential, models []api.HarnessModel, defaultModel string) (api.Harness, error) {
	if cred.Harness == "" {
		cred.Harness = harnessName
	}
	if err := s.Creds.Put(ctx, cred); err != nil {
		return api.Harness{}, err
	}
	now := s.now()
	meta := metadataFor(harnessName)
	rec := &store.HarnessRecord{
		Harness:           harnessName,
		DisplayName:       meta.displayName,
		Status:            api.HarnessAuthStatusAuthenticated,
		AuthMethods:       append([]api.HarnessAuthMethod(nil), meta.authMethods...),
		DefaultModel:      defaultModel,
		Models:            append([]api.HarnessModel(nil), models...),
		ModelsRefreshedAt: &now,
	}
	if err := s.Store.PutHarness(ctx, rec); err != nil {
		return api.Harness{}, err
	}
	return View(harnessName, rec), nil
}

// Logout removes stored credentials and cached catalog state for harnessName.
func (s *Service) Logout(ctx context.Context, harnessName string) error {
	if !harness.Supported(harnessName) {
		return engine.NotFound("harness", harnessName)
	}
	if err := s.Creds.Delete(ctx, harnessName); err != nil {
		return err
	}
	if err := s.Store.DeleteHarness(ctx, harnessName); err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	return nil
}

// RefreshModels re-probes an authenticated harness over ACP and updates its
// cached model catalog.
func (s *Service) RefreshModels(ctx context.Context, harnessName string) (api.Harness, error) {
	if !harness.Supported(harnessName) {
		return api.Harness{}, engine.NotFound("harness", harnessName)
	}
	cred, err := s.Creds.Get(ctx, harnessName)
	if errors.Is(err, harnesscreds.ErrNotFound) {
		return api.Harness{}, engine.Errorf(http.StatusUnprocessableEntity, api.CodeHarnessNotAuthenticated, "harness %q is not authenticated", harnessName)
	}
	if err != nil {
		return api.Harness{}, err
	}
	res, err := s.Broker.ProbeModels(ctx, broker.ModelsRequest{
		Harness:    harnessName,
		Credential: cred,
	})
	if err != nil {
		var apiErr *broker.APIError
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusUnprocessableEntity {
			meta := metadataFor(harnessName)
			msg := apiErr.Message
			if msg == "" {
				msg = "harness authentication failed during model refresh"
			}
			rec := &store.HarnessRecord{
				Harness:      harnessName,
				DisplayName:  meta.displayName,
				Status:       api.HarnessAuthStatusError,
				AuthMethods:  append([]api.HarnessAuthMethod(nil), meta.authMethods...),
				ErrorMessage: msg,
			}
			if existing, getErr := s.Store.GetHarness(ctx, harnessName); getErr == nil {
				rec.DefaultModel = existing.DefaultModel
				rec.Models = existing.Models
				rec.ModelsRefreshedAt = existing.ModelsRefreshedAt
			}
			if putErr := s.Store.PutHarness(ctx, rec); putErr != nil {
				s.log().Warn("record harness refresh error failed", "harness", harnessName, "error", putErr)
			}
			return api.Harness{}, engine.Errorf(http.StatusUnprocessableEntity, api.CodeHarnessNotAuthenticated, "harness %q authentication failed: %s", harnessName, msg)
		}
		return api.Harness{}, mapBrokerError(err)
	}
	now := s.now()
	meta := metadataFor(harnessName)
	rec := &store.HarnessRecord{
		Harness:           harnessName,
		DisplayName:       meta.displayName,
		Status:            api.HarnessAuthStatusAuthenticated,
		AuthMethods:       append([]api.HarnessAuthMethod(nil), meta.authMethods...),
		DefaultModel:      res.DefaultModel,
		Models:            append([]api.HarnessModel(nil), res.Models...),
		ModelsRefreshedAt: &now,
	}
	if err := s.Store.PutHarness(ctx, rec); err != nil {
		return api.Harness{}, err
	}
	return View(harnessName, rec), nil
}

// RefreshAll refreshes every supported harness that currently has stored credentials.
func (s *Service) RefreshAll(ctx context.Context) {
	for _, name := range harness.SupportedNames() {
		if ctx.Err() != nil {
			return
		}
		if _, err := s.Creds.Get(ctx, name); errors.Is(err, harnesscreds.ErrNotFound) {
			continue
		} else if err != nil {
			s.log().Warn("check harness credential failed", "harness", name, "error", err)
			continue
		}
		if _, err := s.RefreshModels(ctx, name); err != nil {
			s.log().Warn("periodic harness model refresh failed", "harness", name, "error", err)
		}
	}
}

func mapBrokerError(err error) error {
	var apiErr *broker.APIError
	if !errors.As(err, &apiErr) {
		return err
	}
	msg := apiErr.Message
	switch apiErr.StatusCode {
	case http.StatusNotFound:
		if msg == "" {
			msg = "not found"
		}
		return engine.Errorf(http.StatusNotFound, api.CodeNotFound, "%s", msg)
	case http.StatusGone:
		if msg == "" {
			msg = "login session expired"
		}
		return engine.Errorf(http.StatusGone, CodeLoginExpired, "%s", msg)
	case http.StatusUnprocessableEntity:
		if msg == "" {
			msg = "invalid harness request or credentials"
		}
		return engine.Errorf(http.StatusUnprocessableEntity, api.CodeInvalidInput, "%s", msg)
	case http.StatusTooManyRequests:
		if msg == "" {
			msg = "too many pending login sessions"
		}
		return engine.Errorf(http.StatusTooManyRequests, api.CodeConcurrencyLimit, "%s", msg)
	default:
		return engine.Errorf(http.StatusInternalServerError, api.CodeInternalError, "harness broker request failed")
	}
}
