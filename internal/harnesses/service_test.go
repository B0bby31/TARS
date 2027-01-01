package harnesses

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/broker"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/harness"
	"github.com/b0bby31/tars/internal/harnesscreds"
	"github.com/b0bby31/tars/internal/store/memory"
	"github.com/b0bby31/tars/pkg/api"
)

type fakeBroker struct {
	validateFn func(ctx context.Context, req broker.ValidateRequest) (*broker.ValidateResponse, error)
	startFn    func(ctx context.Context, req broker.LoginStartRequest) (*broker.LoginStartResponse, error)
	completeFn func(ctx context.Context, loginID string, req broker.LoginCompleteRequest) (*broker.LoginCompleteResponse, error)
	probeFn    func(ctx context.Context, req broker.ModelsRequest) (*broker.ModelsResponse, error)
}

func (f *fakeBroker) Validate(ctx context.Context, req broker.ValidateRequest) (*broker.ValidateResponse, error) {
	return f.validateFn(ctx, req)
}
func (f *fakeBroker) StartLogin(ctx context.Context, req broker.LoginStartRequest) (*broker.LoginStartResponse, error) {
	return f.startFn(ctx, req)
}
func (f *fakeBroker) CompleteLogin(ctx context.Context, loginID string, req broker.LoginCompleteRequest) (*broker.LoginCompleteResponse, error) {
	return f.completeFn(ctx, loginID, req)
}
func (f *fakeBroker) ProbeModels(ctx context.Context, req broker.ModelsRequest) (*broker.ModelsResponse, error) {
	return f.probeFn(ctx, req)
}

func TestServiceLifecycle(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2027, 1, 1, 10, 0, 0, 0, time.UTC)
	st := memory.New()
	defer st.Close()
	creds := harnesscreds.NewMemory()
	fb := &fakeBroker{
		validateFn: func(_ context.Context, req broker.ValidateRequest) (*broker.ValidateResponse, error) {
			return &broker.ValidateResponse{
				Valid:        true,
				Credential:   &harness.Credential{Harness: req.Harness, Env: map[string]string{"ANTHROPIC_API_KEY": req.APIKey}},
				DefaultModel: "claude-sonnet-4",
				Models:       []api.HarnessModel{{ModelID: "claude-sonnet-4", Name: "Sonnet 4"}},
			}, nil
		},
		startFn: func(_ context.Context, req broker.LoginStartRequest) (*broker.LoginStartResponse, error) {
			return &broker.LoginStartResponse{
				LoginID:      "login_abc",
				AuthURL:      "https://auth.example/login",
				ExpiresAt:    now.Add(10 * time.Minute),
				Instructions: "open url",
			}, nil
		},
		completeFn: func(_ context.Context, loginID string, req broker.LoginCompleteRequest) (*broker.LoginCompleteResponse, error) {
			if loginID == "login_expired" {
				return nil, &broker.APIError{StatusCode: http.StatusGone, Code: "GONE", Message: "expired"}
			}
			return &broker.LoginCompleteResponse{
				Credential:   &harness.Credential{Harness: req.Harness, OAuthBundle: []byte("bundle")},
				DefaultModel: "gemini-2.5-pro",
				Models:       []api.HarnessModel{{ModelID: "gemini-2.5-pro", Name: "Gemini 2.5 Pro"}},
			}, nil
		},
		probeFn: func(_ context.Context, req broker.ModelsRequest) (*broker.ModelsResponse, error) {
			if req.Harness == harness.NameAgy {
				return nil, &broker.APIError{StatusCode: http.StatusUnprocessableEntity, Code: "AUTH_FAILED", Message: "token revoked"}
			}
			return &broker.ModelsResponse{
				DefaultModel: "claude-opus-4",
				Models: []api.HarnessModel{
					{ModelID: "claude-opus-4", Name: "Opus 4"},
					{ModelID: "claude-sonnet-4", Name: "Sonnet 4"},
				},
			}, nil
		},
	}

	svc := &Service{Store: st, Creds: creds, Broker: fb, Now: func() time.Time { return now }}

	// Initially both supported harnesses are listed as unauthenticated.
	list, err := svc.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list.Items) != 2 || list.Items[0].Harness != harness.NameAgy || list.Items[1].Harness != harness.NameClaude {
		t.Fatalf("unexpected list: %+v", list.Items)
	}
	for _, h := range list.Items {
		if h.Status != api.HarnessAuthStatusUnauthenticated || len(h.Models) != 0 {
			t.Fatalf("expected unauthenticated empty models: %+v", h)
		}
	}

	// Unknown harness -> 404.
	if _, _, err := svc.Login(ctx, "unknown", api.HarnessLoginRequest{Method: api.HarnessAuthMethodApiKey, APIKey: "x"}); err == nil {
		t.Fatal("expected 404 for unknown harness")
	}

	// Direct API-key login -> 200.
	status, loginResp, err := svc.Login(ctx, harness.NameClaude, api.HarnessLoginRequest{
		Method: api.HarnessAuthMethodApiKey,
		APIKey: "sk-test",
	})
	if err != nil || status != http.StatusOK || loginResp.Status != api.HarnessLoginStatusAuthenticated || loginResp.Harness == nil {
		t.Fatalf("direct login got status=%d resp=%+v err=%v", status, loginResp, err)
	}
	if *loginResp.Harness.DefaultModel != "claude-sonnet-4" {
		t.Fatalf("defaultModel = %v", loginResp.Harness.DefaultModel)
	}

	// 2-step OAuth login -> 202 then complete -> 200.
	status, pending, err := svc.Login(ctx, harness.NameAgy, api.HarnessLoginRequest{Method: api.HarnessAuthMethodOauth})
	if err != nil || status != http.StatusAccepted || pending.Status != api.HarnessLoginStatusPending || pending.LoginID != "login_abc" {
		t.Fatalf("oauth start got status=%d resp=%+v err=%v", status, pending, err)
	}
	done, err := svc.CompleteLogin(ctx, harness.NameAgy, pending.LoginID, api.HarnessLoginCompleteRequest{Code: "c1"})
	if err != nil || done.Status != api.HarnessLoginStatusAuthenticated || *done.Harness.DefaultModel != "gemini-2.5-pro" {
		t.Fatalf("oauth complete got resp=%+v err=%v", done, err)
	}

	// Expired login -> 410.
	_, err = svc.CompleteLogin(ctx, harness.NameAgy, "login_expired", api.HarnessLoginCompleteRequest{Code: "c1"})
	var ee *engine.Error
	if !errors.As(err, &ee) || ee.Status != http.StatusGone {
		t.Fatalf("expected 410 for expired login, got %v", err)
	}

	// RefreshAll updates claude to opus-4 and marks agy as error.
	svc.RefreshAll(ctx)
	list, err = svc.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if list.Items[0].Status != api.HarnessAuthStatusError || list.Items[0].ErrorMessage == nil || *list.Items[0].ErrorMessage != "token revoked" {
		t.Fatalf("expected agy error status, got %+v", list.Items[0])
	}
	if list.Items[1].Status != api.HarnessAuthStatusAuthenticated || *list.Items[1].DefaultModel != "claude-opus-4" || len(list.Items[1].Models) != 2 {
		t.Fatalf("expected claude refreshed, got %+v", list.Items[1])
	}

	// RefreshModels on unauthenticated harness -> 422 HARNESS_NOT_AUTHENTICATED.
	if err := svc.Logout(ctx, harness.NameClaude); err != nil {
		t.Fatal(err)
	}
	_, err = svc.RefreshModels(ctx, harness.NameClaude)
	if !errors.As(err, &ee) || ee.Status != http.StatusUnprocessableEntity || ee.Code != api.CodeHarnessNotAuthenticated {
		t.Fatalf("expected 422 HARNESS_NOT_AUTHENTICATED, got %v", err)
	}
	if _, err := creds.Get(ctx, harness.NameClaude); !errors.Is(err, harnesscreds.ErrNotFound) {
		t.Fatalf("expected cred deleted after logout, got %v", err)
	}
}
