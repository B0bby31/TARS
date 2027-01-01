package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/broker"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/harness"
	"github.com/b0bby31/tars/internal/harnesscreds"
	"github.com/b0bby31/tars/internal/store/postgres/pgtest"
	"github.com/b0bby31/tars/internal/stream"
	"github.com/b0bby31/tars/pkg/api"
)

func startFakeBroker(t *testing.T, initialModel string) (*httptest.Server, string) {
	t.Helper()
	binDir := t.TempDir()
	modelFile := filepath.Join(binDir, "model.txt")
	if err := os.WriteFile(modelFile, []byte(initialModel), 0o600); err != nil {
		t.Fatal(err)
	}
	fakeClaude := filepath.Join(binDir, "fake-claude")
	script := fmt.Sprintf(`#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%%s,"result":{"protocolVersion":1,"agentCapabilities":{}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      id=$(printf '%%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      m=$(cat %q)
      printf '{"jsonrpc":"2.0","id":%%s,"result":{"sessionId":"s1","models":{"currentModelId":"%%s","availableModels":[{"modelId":"%%s","name":"Model %%s"},{"modelId":"claude-alt","name":"Alt"}]}}}\n' "$id" "$m" "$m" "$m"
      ;;
  esac
done
`, modelFile)
	if err := os.WriteFile(fakeClaude, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	fakeLogin := filepath.Join(binDir, "fake-claude-login")
	loginScript := `#!/bin/sh
echo "https://claude.ai/oauth/authorize?client_id=e2e"
IFS= read -r code
if [ "$code" != "ok-code" ]; then exit 1; fi
echo "sk-ant-oat01-e2e-tok"
`
	if err := os.WriteFile(fakeLogin, []byte(loginScript), 0o755); err != nil {
		t.Fatal(err)
	}
	settingsPath := filepath.Join(binDir, "settings.json")
	if err := os.WriteFile(settingsPath, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}

	const brokerTok = "broker-test-token"
	srv, err := broker.NewServer(broker.ServerConfig{
		Token: brokerTok,
		Probe: broker.ProbeConfig{
			BaseSettingsFile: settingsPath,
			ClaudeBin:        fakeClaude,
			Timeout:          5 * time.Second,
		},
		OAuth: &broker.OAuthManager{
			Drivers: map[string]broker.OAuthDriver{
				harness.NameClaude: broker.NewCLIOAuthDriver(broker.CLIOAuthConfig{
					Harness: harness.NameClaude,
					Command: []string{fakeLogin},
				}),
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return ts, brokerTok + "|" + modelFile
}

func doAPI(t *testing.T, baseURL, method, path string, body any) *http.Response {
	t.Helper()
	var rd io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		rd = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, baseURL+path, rd)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestHarnessesEndToEnd(t *testing.T) {
	brokerSrv, meta := startFakeBroker(t, "claude-v1")
	brokerTok, modelFile := splitPair(t, meta)

	creds := harnesscreds.NewMemory()
	cfg := fast()
	a := app.New(app.Config{
		Token:  token,
		Engine: cfg,
		Stream: stream.Options{Keepalive: 100 * time.Millisecond},
		Harnesses: &app.Harnesses{
			Broker:          broker.NewClient(brokerSrv.URL, brokerTok, brokerSrv.Client()),
			Creds:           creds,
			RefreshInterval: 100 * time.Millisecond,
		},
	})
	a.Start()
	srv := httptest.NewServer(a.Handler)
	defer func() {
		srv.CloseClientConnections()
		srv.Close()
		a.Close()
	}()

	// 1. Capabilities advertises harnesses: true.
	res := doAPI(t, srv.URL, http.MethodGet, "/v1/capabilities", nil)
	var caps api.CapabilitiesResponse
	_ = json.NewDecoder(res.Body).Decode(&caps)
	res.Body.Close()
	if !caps.Capabilities.Harnesses {
		t.Fatal("expected capabilities.harnesses=true")
	}

	// 2. Creating a session before login fails with 422 HARNESS_NOT_AUTHENTICATED.
	res = doAPI(t, srv.URL, http.MethodPost, "/v1/sessions", map[string]any{
		"threadId": "s-unauth", "runId": "r1",
		"messages": []any{map[string]any{"id": "m1", "role": "user", "content": "hi"}},
	})
	raw, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusUnprocessableEntity || !bytes.Contains(raw, []byte(api.CodeHarnessNotAuthenticated)) {
		t.Fatalf("expected 422 HARNESS_NOT_AUTHENTICATED, got %d %s", res.StatusCode, raw)
	}

	// 3. Direct api_key login succeeds.
	res = doAPI(t, srv.URL, http.MethodPost, "/v1/harnesses/claude/login", map[string]any{
		"method": "api_key", "apiKey": "sk-e2e-1",
	})
	var lr api.HarnessLoginResponse
	_ = json.NewDecoder(res.Body).Decode(&lr)
	res.Body.Close()
	if res.StatusCode != http.StatusOK || lr.Status != api.HarnessLoginStatusAuthenticated || lr.Harness == nil || *lr.Harness.DefaultModel != "claude-v1" {
		t.Fatalf("direct login got %d %+v", res.StatusCode, lr)
	}

	// 4. Session creation validates model and accepts valid harness/model.
	res = doAPI(t, srv.URL, http.MethodPost, "/v1/sessions", map[string]any{
		"threadId": "s-ok", "runId": "r1",
		"messages":       []any{map[string]any{"id": "m1", "role": "user", "content": "hello"}},
		"forwardedProps": map[string]any{"session": map[string]any{"harness": "claude", "model": "claude-alt"}},
	})
	var sar api.SessionAndRun
	_ = json.NewDecoder(res.Body).Decode(&sar)
	res.Body.Close()
	if res.StatusCode != http.StatusAccepted || sar.Session.Harness != "claude" || sar.Session.Model == nil || *sar.Session.Model != "claude-alt" {
		t.Fatalf("create session got %d %+v", res.StatusCode, sar)
	}

	// 5. Periodic refresh detects new model.
	if err := os.WriteFile(modelFile, []byte("claude-v2"), 0o600); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		res = doAPI(t, srv.URL, http.MethodGet, "/v1/harnesses", nil)
		var list api.HarnessList
		_ = json.NewDecoder(res.Body).Decode(&list)
		res.Body.Close()
		found := false
		for _, h := range list.Items {
			if h.Harness == "claude" && h.DefaultModel != nil && *h.DefaultModel == "claude-v2" {
				found = true
			}
		}
		if found {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("periodic refresh did not update claude defaultModel to claude-v2")
		}
		time.Sleep(50 * time.Millisecond)
	}

	// 6. 2-step OAuth login works end-to-end.
	res = doAPI(t, srv.URL, http.MethodPost, "/v1/harnesses/claude/login", map[string]any{"method": "oauth"})
	var pending api.HarnessLoginResponse
	_ = json.NewDecoder(res.Body).Decode(&pending)
	res.Body.Close()
	if res.StatusCode != http.StatusAccepted || pending.LoginID == "" {
		t.Fatalf("oauth start got %d %+v", res.StatusCode, pending)
	}
	res = doAPI(t, srv.URL, http.MethodPost, "/v1/harnesses/claude/login/"+pending.LoginID+"/complete", map[string]any{"code": "ok-code"})
	var done api.HarnessLoginResponse
	_ = json.NewDecoder(res.Body).Decode(&done)
	res.Body.Close()
	if res.StatusCode != http.StatusOK || done.Status != api.HarnessLoginStatusAuthenticated {
		t.Fatalf("oauth complete got %d %+v", res.StatusCode, done)
	}

	// 7. Logout clears credentials and catalog.
	res = doAPI(t, srv.URL, http.MethodDelete, "/v1/harnesses/claude/auth", nil)
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("logout got %d", res.StatusCode)
	}
	res = doAPI(t, srv.URL, http.MethodGet, "/v1/harnesses", nil)
	var after api.HarnessList
	_ = json.NewDecoder(res.Body).Decode(&after)
	res.Body.Close()
	for _, h := range after.Items {
		if h.Harness == "claude" && h.Status != api.HarnessAuthStatusUnauthenticated {
			t.Fatalf("expected claude unauthenticated after logout, got %+v", h)
		}
	}
}

func TestMultiReplicaHarnesses(t *testing.T) {
	url, schema := pgtest.Schema(t)

	brokerSrv, meta := startFakeBroker(t, "claude-pg-v1")
	brokerTok, modelFile := splitPair(t, meta)

	k8s := fake.NewSimpleClientset()
	creds := harnesscreds.NewKube(k8s, "agent-orchestrator")

	startHarnessReplica := func(agents bool) *replica {
		cfg := fast()
		cfg.NoAdmission = !agents
		a := app.New(app.Config{
			Token:  token,
			Store:  pgtest.OpenSchema(t, url, schema),
			Engine: cfg,
			Stream: stream.Options{Keepalive: 100 * time.Millisecond},
			Harnesses: &app.Harnesses{
				Broker:          broker.NewClient(brokerSrv.URL, brokerTok, brokerSrv.Client()),
				Creds:           creds,
				RefreshInterval: time.Hour,
			},
		})
		a.Start()
		srv := httptest.NewServer(a.Handler)
		t.Cleanup(func() {
			srv.CloseClientConnections()
			srv.Close()
			a.Close()
		})
		return &replica{app: a, srv: srv}
	}

	repA := startHarnessReplica(true)
	repB := startHarnessReplica(false)

	// Login on replica A -> Secret stored in K8s + catalog stored in Postgres.
	res := doAPI(t, repA.srv.URL, http.MethodPost, "/v1/harnesses/claude/login", map[string]any{
		"method": "api_key", "apiKey": "sk-pg-secret",
	})
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("replica A login = %d", res.StatusCode)
	}
	if _, err := creds.Get(context.Background(), harness.NameClaude); err != nil {
		t.Fatalf("expected K8s Secret persisted after replica A login: %v", err)
	}

	// Replica B lists the same models from Postgres.
	res = doAPI(t, repB.srv.URL, http.MethodGet, "/v1/harnesses", nil)
	var list api.HarnessList
	_ = json.NewDecoder(res.Body).Decode(&list)
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("replica B list = %d", res.StatusCode)
	}
	if dm := findDefaultModel(list, "claude"); dm != "claude-pg-v1" {
		t.Fatalf("replica B saw defaultModel=%q, want claude-pg-v1", dm)
	}

	// Refresh on replica B -> replica A sees the updated model.
	if err := os.WriteFile(modelFile, []byte("claude-pg-v2"), 0o600); err != nil {
		t.Fatal(err)
	}
	res = doAPI(t, repB.srv.URL, http.MethodPost, "/v1/harnesses/claude/models/refresh", nil)
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("replica B refresh = %d", res.StatusCode)
	}

	res = doAPI(t, repA.srv.URL, http.MethodGet, "/v1/harnesses", nil)
	list = api.HarnessList{}
	_ = json.NewDecoder(res.Body).Decode(&list)
	res.Body.Close()
	if dm := findDefaultModel(list, "claude"); dm != "claude-pg-v2" {
		t.Fatalf("replica A saw defaultModel=%q, want claude-pg-v2", dm)
	}

	// Replica B creates a session with the refreshed model.
	res = doAPI(t, repB.srv.URL, http.MethodPost, "/v1/sessions", map[string]any{
		"threadId": "s-multi", "runId": "r1",
		"messages":       []any{map[string]any{"id": "m1", "role": "user", "content": "hi"}},
		"forwardedProps": map[string]any{"session": map[string]any{"harness": "claude", "model": "claude-pg-v2"}},
	})
	var sar api.SessionAndRun
	_ = json.NewDecoder(res.Body).Decode(&sar)
	res.Body.Close()
	if res.StatusCode != http.StatusAccepted || sar.Session.Harness != "claude" || sar.Session.Model == nil || *sar.Session.Model != "claude-pg-v2" {
		t.Fatalf("replica B create session got %d %+v", res.StatusCode, sar)
	}

	// Wait for replica A to run it through ACP (inprocess fakeharness handles session/set_model).
	deadline := time.Now().Add(5 * time.Second)
	for {
		res = doAPI(t, repA.srv.URL, http.MethodGet, "/v1/sessions/s-multi", nil)
		var sess api.Session
		_ = json.NewDecoder(res.Body).Decode(&sess)
		res.Body.Close()
		if sess.Status == api.SessionStatusIdle {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("session s-multi did not reach idle, last status=%s err=%v", sess.Status, sess.ErrorMessage)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func findDefaultModel(list api.HarnessList, name string) string {
	for _, h := range list.Items {
		if h.Harness == name && h.DefaultModel != nil {
			return *h.DefaultModel
		}
	}
	return ""
}

func splitPair(t *testing.T, s string) (string, string) {
	t.Helper()
	var a, b string
	for i := 0; i < len(s); i++ {
		if s[i] == '|' {
			a, b = s[:i], s[i+1:]
			return a, b
		}
	}
	t.Fatalf("missing separator in %q", s)
	return "", ""
}

// Compile-time check that engine.Config is referenced cleanly.
var _ = engine.Config{}
