package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/harness"
	"github.com/b0bby31/tars/pkg/api"
)

func TestExtractModels(t *testing.T) {
	resp := acp.NewSessionResponse{
		SessionID: "sess_1",
		Models: &acp.SessionModelState{
			CurrentModelID: "claude-sonnet-4",
			AvailableModels: []acp.SessionModelInfo{
				{ModelID: "claude-sonnet-4", Name: "Sonnet 4", Description: "balanced"},
				{ModelID: "claude-opus-4"},
			},
		},
		ConfigOptions: []acp.SessionConfigOption{
			{
				ID:       "theme",
				Category: "appearance",
				Options:  json.RawMessage(`[{"value":"dark","name":"Dark"}]`),
			},
			{
				ID:       "model",
				Category: "model",
				Options: json.RawMessage(`[
					{"value":"claude-opus-4","name":"Opus 4","description":"flagship"},
					{"group":"g1","name":"Group","options":[
						{"value":"gemini-2.5-pro","name":"Gemini 2.5 Pro","description":"reasoning"}
					]}
				]`),
			},
		},
	}

	models, def := ExtractModels(resp)
	if def != "claude-sonnet-4" {
		t.Fatalf("defaultModel = %q, want claude-sonnet-4", def)
	}
	want := []api.HarnessModel{
		{ModelID: "claude-sonnet-4", Name: "Sonnet 4", Description: "balanced"},
		{ModelID: "claude-opus-4", Name: "Opus 4", Description: "flagship"},
		{ModelID: "gemini-2.5-pro", Name: "Gemini 2.5 Pro", Description: "reasoning"},
	}
	if !reflect.DeepEqual(models, want) {
		t.Fatalf("models = %+v, want %+v", models, want)
	}

	// ConfigOptions-only response with default taken from currentValue.
	configOnly := acp.NewSessionResponse{
		SessionID: "sess_2",
		ConfigOptions: []acp.SessionConfigOption{
			{
				ID:           "model",
				CurrentValue: json.RawMessage(`"m2"`),
				Options:      json.RawMessage(`[{"value":"m1"},{"value":"m2","name":"Model Two"}]`),
			},
		},
	}
	models, def = ExtractModels(configOnly)
	if def != "m2" || len(models) != 2 || models[0].Name != "m1" {
		t.Fatalf("configOnly got def=%q models=%+v", def, models)
	}

	// Missing currentModelId defaults to first discovered model.
	firstDefault := acp.NewSessionResponse{
		SessionID: "sess_3",
		Models: &acp.SessionModelState{
			AvailableModels: []acp.SessionModelInfo{{ModelID: "first"}, {ModelID: "second"}},
		},
	}
	_, def = ExtractModels(firstDefault)
	if def != "first" {
		t.Fatalf("firstDefault = %q, want first", def)
	}
}

func TestProbeModels(t *testing.T) {
	binDir := t.TempDir()
	fakeClaude := writeExecutable(t, binDir, "fake-claude", `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      if [ "$ANTHROPIC_API_KEY" = "bad-key" ]; then
        printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32000,"message":"invalid api key bad-key"}}\n' "$id"
        exit 0
      fi
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"s1","models":{"currentModelId":"claude-sonnet-4","availableModels":[{"modelId":"claude-sonnet-4","name":"Sonnet 4"}]}}}\n' "$id"
      ;;
  esac
done
`)
	settingsPath := filepath.Join(binDir, "settings.json")
	if err := os.WriteFile(settingsPath, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := ProbeConfig{
		BaseSettingsFile: settingsPath,
		ClaudeBin:        fakeClaude,
		Timeout:          5 * time.Second,
	}

	cred, err := BuildDirectCredential(harness.NameClaude, "sk-good-key", "")
	if err != nil {
		t.Fatalf("BuildDirectCredential: %v", err)
	}
	models, def, err := ProbeModels(context.Background(), harness.NameClaude, cred, cfg)
	if err != nil {
		t.Fatalf("ProbeModels: %v", err)
	}
	if def != "claude-sonnet-4" || len(models) != 1 || models[0].ModelID != "claude-sonnet-4" {
		t.Fatalf("got def=%q models=%+v", def, models)
	}

	// Auth failure wraps *acp.Error as *AuthError and redacts credential value.
	badCred, err := BuildDirectCredential(harness.NameClaude, "bad-key", "")
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = ProbeModels(context.Background(), harness.NameClaude, badCred, cfg)
	var authErr *AuthError
	if !errors.As(err, &authErr) {
		t.Fatalf("expected *AuthError, got %T: %v", err, err)
	}
	if strings.Contains(authErr.Error(), "bad-key") {
		t.Fatalf("error leaked credential value: %v", authErr)
	}
}

func TestServerAuthAndDirectValidate(t *testing.T) {
	binDir := t.TempDir()
	fakeClaude := writeFakeACPScript(t, binDir, "fake-claude", "claude-sonnet-4", "Sonnet 4")
	settingsPath := filepath.Join(binDir, "settings.json")
	if err := os.WriteFile(settingsPath, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}

	srv, err := NewServer(ServerConfig{
		Token: "broker-secret",
		Probe: ProbeConfig{BaseSettingsFile: settingsPath, ClaudeBin: fakeClaude, Timeout: 5 * time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Healthz is unauthenticated and returns 204.
	resp, err := http.Get(ts.URL + PathHealthz)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("/healthz status = %d, want 204", resp.StatusCode)
	}

	// Missing/wrong bearer token returns 401 with Cache-Control: no-store.
	unauthClient := NewClient(ts.URL, "wrong", nil)
	_, err = unauthClient.Validate(context.Background(), ValidateRequest{Harness: harness.NameClaude, APIKey: "sk-1234"})
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 APIError, got %v", err)
	}

	// Unsupported harness returns 404.
	client := NewClient(ts.URL, "broker-secret", nil)
	_, err = client.Validate(context.Background(), ValidateRequest{Harness: "unknown", APIKey: "sk-1234"})
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 APIError, got %v", err)
	}

	// Direct API-key validation succeeds and sets Cache-Control: no-store.
	req, _ := http.NewRequest(http.MethodPost, ts.URL+PathValidate, strings.NewReader(`{"harness":"claude","apiKey":"sk-valid-1234"}`))
	req.Header.Set("Authorization", "Bearer broker-secret")
	req.Header.Set("Content-Type", "application/json")
	httpResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer httpResp.Body.Close()
	if httpResp.StatusCode != http.StatusOK {
		t.Fatalf("validate status = %d, want 200", httpResp.StatusCode)
	}
	if got := httpResp.Header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	var vr ValidateResponse
	if err := json.NewDecoder(httpResp.Body).Decode(&vr); err != nil {
		t.Fatal(err)
	}
	if !vr.Valid || vr.DefaultModel != "claude-sonnet-4" || vr.Credential.Env["ANTHROPIC_API_KEY"] != "sk-valid-1234" {
		t.Fatalf("unexpected ValidateResponse: %+v", vr)
	}
}

func TestOAuthTwoStepFlowAndExpiry(t *testing.T) {
	binDir := t.TempDir()
	// Fake claude login script emits ANSI-colored auth URL and reads a code from stdin.
	fakeClaudeLogin := writeExecutable(t, binDir, "fake-claude-login", `#!/bin/sh
printf '\033[32mOpen https://claude.ai/oauth/authorize?client_id=test\033[0m\n'
IFS= read -r code
if [ "$code" != "good-code" ]; then
  exit 1
fi
printf 'Token: sk-ant-oat01-test-token-123\n'
`)
	// Fake agy login script starts a loopback HTTP listener, emits authUrl with redirect_uri,
	// writes .gemini/oauth_creds.json on callback, and exits 0.
	fakeAgyLogin := writeExecutable(t, binDir, "fake-agy-login", `#!/usr/bin/env python3
import http.server, os, threading, urllib.parse

done = threading.Event()
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        if q.get("code") == ["agy-cb-code"]:
            d = os.path.join(os.environ["HOME"], ".gemini")
            os.makedirs(d, exist_ok=True)
            with open(os.path.join(d, "oauth_creds.json"), "w") as f:
                f.write('{"refresh":"agy-tok"}')
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
        else:
            self.send_response(400)
            self.end_headers()
        done.set()
    def log_message(self, *args):
        pass

srv = http.server.HTTPServer(("127.0.0.1", 0), H)
port = srv.server_address[1]
t = threading.Thread(target=srv.serve_forever, daemon=True)
t.start()
redirect = urllib.parse.quote(f"http://127.0.0.1:{port}/cb", safe="")
print(f"Visit https://accounts.example.com/auth?redirect_uri={redirect}", flush=True)
done.wait(timeout=10)
srv.shutdown()
`)

	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	mgr := &OAuthManager{
		TTL:        5 * time.Minute,
		MaxPending: 4,
		Now:        func() time.Time { return now },
		Drivers: map[string]OAuthDriver{
			harness.NameClaude: NewCLIOAuthDriver(CLIOAuthConfig{
				Harness: harness.NameClaude,
				Command: []string{fakeClaudeLogin},
			}),
			harness.NameAgy: NewCLIOAuthDriver(CLIOAuthConfig{
				Harness: harness.NameAgy,
				Command: []string{fakeAgyLogin},
			}),
		},
	}
	defer mgr.Close()

	// 1. Claude stdin-code flow.
	start, err := mgr.Start(context.Background(), harness.NameClaude, "")
	if err != nil {
		t.Fatalf("claude Start: %v", err)
	}
	if !strings.HasPrefix(start.LoginID, "login_") || start.AuthURL != "https://claude.ai/oauth/authorize?client_id=test" {
		t.Fatalf("unexpected start: %+v", start)
	}
	// Wrong harness mismatch returns ErrLoginNotFound without deleting session.
	if _, _, err := mgr.Complete(context.Background(), harness.NameAgy, start.LoginID, "good-code", ""); !errors.Is(err, ErrLoginNotFound) {
		t.Fatalf("expected ErrLoginNotFound on harness mismatch, got %v", err)
	}
	hName, cred, err := mgr.Complete(context.Background(), harness.NameClaude, start.LoginID, "good-code", "")
	if err != nil {
		t.Fatalf("claude Complete: %v", err)
	}
	if hName != harness.NameClaude || cred.Env["CLAUDE_CODE_OAUTH_TOKEN"] != "sk-ant-oat01-test-token-123" {
		t.Fatalf("unexpected claude cred: %s %+v", hName, cred)
	}
	// One-shot: second complete returns ErrLoginNotFound.
	if _, _, err := mgr.Complete(context.Background(), harness.NameClaude, start.LoginID, "good-code", ""); !errors.Is(err, ErrLoginNotFound) {
		t.Fatalf("expected ErrLoginNotFound on replay, got %v", err)
	}

	// 2. Agy loopback callback replay flow.
	if _, err := os.Stat("/usr/bin/python3"); err == nil {
		agyStart, err := mgr.Start(context.Background(), harness.NameAgy, "")
		if err != nil {
			t.Fatalf("agy Start: %v", err)
		}
		port, _ := parseLoopbackRedirect(agyStart.AuthURL)
		if port <= 0 {
			t.Fatalf("expected loopback port in %q", agyStart.AuthURL)
		}
		cbURL := fmt.Sprintf("http://localhost:%d/cb?code=agy-cb-code&state=s1", port)
		_, agyCred, err := mgr.Complete(context.Background(), harness.NameAgy, agyStart.LoginID, "", cbURL)
		if err != nil {
			t.Fatalf("agy Complete: %v", err)
		}
		if len(agyCred.OAuthBundle) == 0 {
			t.Fatal("expected non-empty agy OAuthBundle")
		}
	}

	// 3. SSRF protection on loopback replay.
	hit := false
	victim := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit = true
		w.WriteHeader(http.StatusOK)
	}))
	defer victim.Close()
	if err := replayLoopbackCallback(context.Background(), victim.Client(), 12345, "/cb", victim.URL+"/cb?code=x"); err == nil {
		t.Fatal("expected SSRF rejection for mismatched port")
	}
	if err := replayLoopbackCallback(context.Background(), victim.Client(), 12345, "/cb", "http://169.254.169.254/latest/meta-data?code=x"); err == nil {
		t.Fatal("expected SSRF rejection for metadata IP")
	}
	if err := replayLoopbackCallback(context.Background(), victim.Client(), 12345, "/cb", "https://evil.example/cb?code=x"); err == nil {
		t.Fatal("expected SSRF rejection for non-loopback host")
	}
	if hit {
		t.Fatal("SSRF victim server was contacted")
	}

	// 4. Expiry returns ErrLoginExpired and cleans up.
	expStart, err := mgr.Start(context.Background(), harness.NameClaude, "")
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(6 * time.Minute)
	if _, _, err := mgr.Complete(context.Background(), harness.NameClaude, expStart.LoginID, "good-code", ""); !errors.Is(err, ErrLoginExpired) {
		t.Fatalf("expected ErrLoginExpired, got %v", err)
	}

	// 5. Close cleans up pending sessions.
	if _, err := mgr.Start(context.Background(), harness.NameClaude, ""); err != nil {
		t.Fatal(err)
	}
	if mgr.PendingCount() != 1 {
		t.Fatalf("PendingCount = %d, want 1", mgr.PendingCount())
	}
	mgr.Close()
	if mgr.PendingCount() != 0 {
		t.Fatalf("PendingCount after Close = %d, want 0", mgr.PendingCount())
	}
}

func TestClientRoundTrip(t *testing.T) {
	binDir := t.TempDir()
	fakeClaude := writeFakeACPScript(t, binDir, "fake-claude", "claude-sonnet-4", "Sonnet 4")
	fakeClaudeLogin := writeExecutable(t, binDir, "fake-claude-login", `#!/bin/sh
echo "https://claude.ai/oauth/authorize?client_id=rt"
IFS= read -r code
echo "sk-ant-oat01-roundtrip"
`)
	settingsPath := filepath.Join(binDir, "settings.json")
	if err := os.WriteFile(settingsPath, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}

	mgr := &OAuthManager{
		Drivers: map[string]OAuthDriver{
			harness.NameClaude: NewCLIOAuthDriver(CLIOAuthConfig{
				Harness: harness.NameClaude,
				Command: []string{fakeClaudeLogin},
			}),
		},
	}
	srv, err := NewServer(ServerConfig{
		Token: "tok-rt",
		Probe: ProbeConfig{BaseSettingsFile: settingsPath, ClaudeBin: fakeClaude, Timeout: 5 * time.Second},
		OAuth: mgr,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	ts := httptest.NewServer(srv)
	defer ts.Close()

	client := NewClient(ts.URL, "tok-rt", ts.Client())

	start, err := client.StartLogin(context.Background(), LoginStartRequest{Harness: harness.NameClaude})
	if err != nil {
		t.Fatalf("StartLogin: %v", err)
	}
	done, err := client.CompleteLogin(context.Background(), start.LoginID, LoginCompleteRequest{
		Harness: harness.NameClaude,
		Code:    "abc",
	})
	if err != nil {
		t.Fatalf("CompleteLogin: %v", err)
	}
	if done.Credential.Env["CLAUDE_CODE_OAUTH_TOKEN"] != "sk-ant-oat01-roundtrip" || done.DefaultModel != "claude-sonnet-4" {
		t.Fatalf("unexpected CompleteLogin response: %+v", done)
	}

	modelsResp, err := client.ProbeModels(context.Background(), ModelsRequest{
		Harness:    harness.NameClaude,
		Credential: done.Credential,
	})
	if err != nil {
		t.Fatalf("ProbeModels: %v", err)
	}
	if modelsResp.DefaultModel != "claude-sonnet-4" || len(modelsResp.Models) != 1 {
		t.Fatalf("unexpected ModelsResponse: %+v", modelsResp)
	}
}

func writeExecutable(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func writeFakeACPScript(t *testing.T, dir, name, modelID, modelName string) string {
	t.Helper()
	script := fmt.Sprintf(`#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%%s,"result":{"protocolVersion":1,"agentCapabilities":{}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      id=$(printf '%%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%%s,"result":{"sessionId":"s1","models":{"currentModelId":"%s","availableModels":[{"modelId":"%s","name":"%s"}]}}}\n' "$id"
      ;;
  esac
done
`, modelID, modelID, modelName)
	return writeExecutable(t, dir, name, script)
}
