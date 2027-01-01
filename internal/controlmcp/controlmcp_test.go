package controlmcp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/runtime/inprocess"
	"github.com/b0bby31/tars/internal/store/memory"
	"github.com/b0bby31/tars/pkg/api"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestWaitIsCappedBeforeItOverflows(t *testing.T) {
	for seconds, want := range map[int64]time.Duration{
		0: defaultWait, -5: defaultWait, 1: time.Second, 1800: maxWait, 1801: maxWait,
		math.MaxInt64/int64(time.Second) + 1: maxWait, math.MaxInt64: maxWait,
	} {
		if got := waitFor(seconds); got != want {
			t.Errorf("timeoutSeconds %d waits %s, want %s", seconds, got, want)
		}
	}
}

type bearer struct{ token string }

func (b bearer) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+b.token)
	return http.DefaultTransport.RoundTrip(req)
}

// lead starts a control plane with one session that may call it, and
// returns its address, the session's token and a child of it.
func lead(t *testing.T, logs func(context.Context, string, *int64, bool) (io.ReadCloser, error)) (url, token, child string) {
	t.Helper()
	limits := api.ProfileLimits{DefaultRunTimeoutSeconds: 60, MaxRunTimeoutSeconds: 600, DefaultIdleTTLSeconds: 60, MaxIdleTTLSeconds: 600, MaxLifetimeSeconds: 3600}
	profiles := engine.StaticProfiles{
		{Name: "default", Runnable: true, Limits: limits},
		{Name: "lead", Runnable: true, Limits: limits, Orchestration: api.ProfileOrchestration{AllowSpawn: true, AllowedChildProfiles: []string{"default"}}},
	}
	rt := &inprocess.Runtime{}
	e := engine.New(memory.New(), profiles, rt, engine.Config{
		Capabilities: engine.Capabilities{SessionTrees: true},
		ReapInterval: 20 * time.Millisecond, PollInterval: 100 * time.Millisecond, FlushInterval: 2 * time.Millisecond,
	})
	rt.Attach = e.Attach
	e.Start()
	t.Cleanup(e.Stop)
	ctx := context.Background()
	req, err := engine.ParseRequest([]byte(`{"threadId":"lead","runId":"r1","messages":[{"id":"u1","role":"user","content":"hello"}],"forwardedProps":{"session":{"profile":"lead"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Submit(ctx, "", "", req); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if s, err := e.Store().GetSession(ctx, "lead"); err == nil && s.Status == api.SessionStatusIdle {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the lead did not become idle")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if token, err = e.ControlToken(ctx, "lead"); err != nil || token == "" {
		t.Fatalf("control token: %q %v", token, err)
	}
	caller, err := e.Authenticate(ctx, token)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := e.Spawn(ctx, caller, engine.SpawnRequest{Profile: "default", Prompt: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer((&Server{Engine: e, Logs: logs, Version: "test"}).Handler())
	t.Cleanup(srv.Close)
	return srv.URL, token, sub.Session.ID
}

func call(t *testing.T, url, token, tool string, args any) (string, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil)
	cs, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: url, HTTPClient: &http.Client{Transport: bearer{token}}, DisableStandaloneSSE: true}, nil)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer cs.Close()
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		return err.Error(), true
	}
	var parts []string
	for _, c := range res.Content {
		if text, ok := c.(*mcp.TextContent); ok {
			parts = append(parts, text.Text)
		}
	}
	return strings.Join(parts, "\n"), res.IsError
}

// TestFailuresAreNotRetold: an agent is told the API's errors as they are,
// and of any other failure only that there was one.
func TestFailuresAreNotRetold(t *testing.T) {
	secret := `pq: password authentication failed for user "tars" at 10.0.3.7:5432`
	url, token, child := lead(t, func(context.Context, string, *int64, bool) (io.ReadCloser, error) {
		return nil, errors.New(secret)
	})
	out, failed := call(t, url, token, "get_session_logs", map[string]any{"sessionId": child})
	if !failed || !strings.Contains(out, api.CodeInternalError) || strings.Contains(out, "pq:") || strings.Contains(out, "10.0.3.7") {
		t.Fatalf("an internal failure was told as %q (failed %v)", out, failed)
	}
	out, failed = call(t, url, token, "get_session_logs", map[string]any{"sessionId": "someone-else"})
	if !failed || !strings.Contains(out, api.CodeNotFound) {
		t.Fatalf("an API error was told as %q (failed %v)", out, failed)
	}
	out, failed = call(t, url, token, "get_session_logs", map[string]any{"sessionId": child, "tailLines": -3})
	if !failed || !strings.Contains(out, api.CodeInvalidInput) {
		t.Fatalf("negative tailLines answered %q (failed %v)", out, failed)
	}
}

// TestRequestBodyIsBounded: a caller cannot make the orchestrator read a
// body of any size.
func TestRequestBodyIsBounded(t *testing.T) {
	var asked []int64
	url, token, child := lead(t, func(_ context.Context, _ string, tail *int64, _ bool) (io.ReadCloser, error) {
		asked = append(asked, *tail)
		return io.NopCloser(strings.NewReader("a line\n")), nil
	})
	post := func(padding int) (int, string) {
		body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{
			"name": "get_session_logs", "arguments": map[string]any{"sessionId": child, "tailLines": 7},
			"_meta": map[string]any{"padding": strings.Repeat("x", padding)},
		}})
		req, _ := http.NewRequest(http.MethodPost, url, strings.NewReader(string(body)))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(raw)
	}
	// The padding goes where the server reads it and makes nothing of it.
	if status, text := post(1 << 10); status != http.StatusOK || len(asked) != 1 || asked[0] != 7 {
		t.Fatalf("a small body answered %d %s, and the tool ran %v", status, text, asked)
	}
	if status, text := post(maxBody + 1); status < 400 || len(asked) != 1 {
		t.Fatalf("a body over the limit answered %d %.200s, and the tool ran %d times", status, text, len(asked))
	}
}

func TestSpawnSessionPassesHarnessAndModel(t *testing.T) {
	url, token, _ := lead(t, nil)
	out, failed := call(t, url, token, "spawn_session", map[string]any{
		"profile": "default",
		"prompt":  "hello child",
		"harness": "claude",
		"model":   "claude-opus-4",
	})
	if failed {
		t.Fatalf("spawn_session failed: %s", out)
	}
	var resp map[string]any
	if err := json.Unmarshal([]byte(out), &resp); err != nil {
		t.Fatalf("decode response %q: %v", out, err)
	}
	if resp["harness"] != "claude" || resp["model"] != "claude-opus-4" {
		t.Fatalf("spawn_session response = %+v, want harness=claude model=claude-opus-4", resp)
	}
}
