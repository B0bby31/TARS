package httpapi_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/internal/httpapi"
	"github.com/b0bby31/tars/internal/stream"
	"github.com/b0bby31/tars/pkg/api"
)

const token = "test-token"

func serve(t *testing.T, cfg engine.Config) string {
	t.Helper()
	cfg.CancelGrace, cfg.ReapInterval, cfg.PollInterval, cfg.FlushInterval = 200*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond, 2*time.Millisecond
	a := app.New(app.Config{Token: token, Engine: cfg, Stream: stream.Options{Keepalive: 30 * time.Millisecond}})
	a.Start()
	srv := httptest.NewServer(a.Handler)
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
		a.Close()
	})
	return srv.URL
}

func request(t *testing.T, method, url, body string, headers ...string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { res.Body.Close() })
	return res
}

func wantError(t *testing.T, res *http.Response, status int, code string) {
	t.Helper()
	raw, _ := io.ReadAll(res.Body)
	var envelope api.ErrorEnvelope
	_ = json.Unmarshal(raw, &envelope)
	if res.StatusCode != status || envelope.Error.Code != code || envelope.Error.Message == "" {
		t.Fatalf("%s %s: got %d %s, want %d %s", res.Request.Method, res.Request.URL, res.StatusCode, raw, status, code)
	}
	if ct := res.Header.Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Fatalf("error content type %q", ct)
	}
}

func input(thread, run, text string) string {
	raw, _ := json.Marshal(map[string]any{"threadId": thread, "runId": run,
		"messages": []any{map[string]any{"id": "u-" + run, "role": "user", "content": text}}})
	return string(raw)
}

// lines reads an SSE body line by line with a deadline.
func lines(t *testing.T, res *http.Response) func() string {
	t.Helper()
	ch := make(chan string, 256)
	go func() {
		defer close(ch)
		scanner := bufio.NewScanner(res.Body)
		scanner.Buffer(make([]byte, 1<<20), 1<<20)
		for scanner.Scan() {
			ch <- scanner.Text()
		}
	}()
	return func() string {
		select {
		case line, ok := <-ch:
			if !ok {
				return "<closed>"
			}
			return line
		case <-time.After(5 * time.Second):
			t.Fatal("no line within 5s")
			return ""
		}
	}
}

// TestMalformedParametersAreInvalidInput covers what the contract leaves
// open: TARS answers 422 for a malformed parameter on every endpoint.
func TestMalformedParametersAreInvalidInput(t *testing.T) {
	base := serve(t, engine.Config{})
	res := request(t, http.MethodPost, base+"/v1/sessions", input("s", "r1", "hello"), "Accept", "text/event-stream")
	_, _ = io.ReadAll(res.Body)
	for _, tc := range []struct{ method, path, body string }{
		{"GET", "/v1/sessions/s/events?afterSeq=-1", ""},
		{"GET", "/v1/sessions/s/events?afterSeq=soon", ""},
		{"GET", "/v1/sessions/s/events?compact=perhaps", ""},
		{"GET", "/v1/events?afterSeq=x", ""},
		{"GET", "/v1/sessions/s/runs?limit=0", ""},
		{"GET", "/v1/sessions/s/runs?cursor=nope", ""},
		{"GET", "/v1/profiles?limit=-3", ""},
		{"GET", "/v1/profiles?cursor=%25", ""},
		{"GET", "/v1/sessions/s/logs?tail=-1", ""},
		{"GET", "/v1/sessions/s/logs?follow=perhaps", ""},
		{"POST", "/v1/sessions/s/close?cascade=maybe", ""},
		{"POST", "/v1/sessions/s/cancel", `{"runId": 7}`},
		{"POST", "/v1/sessions/s/cancel", `[]`},
	} {
		wantError(t, request(t, tc.method, base+tc.path, tc.body), http.StatusUnprocessableEntity, api.CodeInvalidInput)
	}
	wantError(t, request(t, "GET", base+"/v1/sessions/s/events", "", "Last-Event-ID", "abc"), http.StatusUnprocessableEntity, api.CodeInvalidInput)
	wantError(t, request(t, "POST", base+"/v1/sessions/s/cancel", `{"runId":`), http.StatusBadRequest, api.CodeInvalidInput)
}

func TestRoutingAndAuthentication(t *testing.T) {
	base := serve(t, engine.Config{})
	wantError(t, request(t, "GET", base+"/v1/nothing", ""), http.StatusNotFound, api.CodeNotFound)
	wantError(t, request(t, "DELETE", base+"/v1/sessions", ""), http.StatusNotFound, api.CodeNotFound)
	wantError(t, request(t, "GET", base+"/healthz", ""), http.StatusNotFound, api.CodeNotFound)
	wantError(t, request(t, "GET", base+"/v1/capabilities", "", "Authorization", "Bearer wrong"), http.StatusUnauthorized, api.CodeUnauthenticated)
	wantError(t, request(t, "GET", base+"/v1/capabilities", "", "Authorization", token), http.StatusUnauthorized, api.CodeUnauthenticated)
	// A disabled feature answers 501 before it looks anything up.
	wantError(t, request(t, "GET", base+"/v1/sessions/no-such-session/artifacts", ""), http.StatusNotImplemented, api.CodeCapabilityUnsupported)

	// JSON is the default; an event stream must be asked for.
	for _, accept := range []string{"", "*/*", "application/json"} {
		res := request(t, "POST", base+"/v1/sessions", input("accept-"+fmt.Sprint(len(accept)), "r1", "hello"), "Accept", accept)
		if res.StatusCode != http.StatusAccepted || !strings.HasPrefix(res.Header.Get("Content-Type"), "application/json") {
			t.Fatalf("Accept %q: status %d content type %q", accept, res.StatusCode, res.Header.Get("Content-Type"))
		}
	}
	res := request(t, "POST", base+"/v1/sessions", input("accept-sse", "r1", "hello"), "Accept", "text/event-stream, application/json;q=0.5")
	if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != "text/event-stream; charset=utf-8" {
		t.Fatalf("status %d content type %q", res.StatusCode, res.Header.Get("Content-Type"))
	}
}

// TestQueuedStreamsWaitAndEndWithATerminalEvent: while a session waits for
// capacity its streams carry keepalives, and a run that never starts still
// ends its POST stream with a terminal event.
func TestQueuedStreamsWaitAndEndWithATerminalEvent(t *testing.T) {
	base := serve(t, engine.Config{MaxActiveSessions: 1})
	hang := fakeharness.Script{Steps: []fakeharness.Step{{Hang: true}}}.Prompt("")
	holder := request(t, "POST", base+"/v1/sessions", input("holder", "r1", hang), "Accept", "text/event-stream")
	nextHolder := lines(t, holder)
	for !strings.HasPrefix(nextHolder(), "data: ") {
	}

	post := request(t, "POST", base+"/v1/sessions", input("waiting", "r1", "hello"), "Accept", "text/event-stream")
	attach := request(t, "GET", base+"/v1/sessions/waiting/events", "")
	nextPost, nextAttach := lines(t, post), lines(t, attach)
	for _, next := range []func() string{nextPost, nextAttach} {
		if got := next(); got != ": keepalive" {
			t.Fatalf("a queued session's stream sent %q, want a keepalive", got)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", base+"/v1/sessions/waiting/cancel", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := http.DefaultClient.Do(req)
	if err != nil || res.StatusCode != http.StatusAccepted {
		t.Fatalf("cancel: %v %v", err, res)
	}
	res.Body.Close()

	var data []string
	for {
		line := nextPost()
		if line == "<closed>" {
			break
		}
		if strings.HasPrefix(line, "data: ") {
			data = append(data, line)
		}
	}
	if len(data) != 2 || !strings.Contains(data[0], `"RUN_STARTED"`) || !strings.Contains(data[1], `"outcome":{"type":"cancelled"}`) {
		t.Fatalf("the cancelled queued run's stream carried %v", data)
	}
	if strings.Contains(data[0], `"input"`) {
		t.Fatal("the POST stream echoed the input")
	}
	// The observer sees the same run, with the input.
	for {
		line := nextAttach()
		if strings.HasPrefix(line, "data: ") {
			if !strings.Contains(line, `"RUN_STARTED"`) || !strings.Contains(line, `"input"`) {
				t.Fatalf("the observer's first event was %s", line)
			}
			break
		}
	}
}

// TestAcceptWeights: the POST answers with a stream only to a client that
// asks for one and does not want JSON more.
func TestAcceptWeights(t *testing.T) {
	base := serve(t, engine.Config{})
	cases := []struct {
		accept string
		stream bool
	}{
		{"text/event-stream", true},
		{"text/event-stream, application/json", true},
		{"application/json;q=0.2, text/event-stream;q=0.9", true},
		{"text/event-stream;q=0.5, */*;q=0.1", true},
		{"text/event-stream;q=0, application/json", false},
		{"text/event-stream;q=0", false},
		{"application/json, text/event-stream;q=0.5", false},
		{"text/event-stream;q=0.5, */*", false},
		{"*/*", false},
		{"", false},
	}
	for i, c := range cases {
		res := request(t, http.MethodPost, base+"/v1/sessions", input(fmt.Sprintf("accept-%d", i), "r1", "hello"), "Accept", c.accept)
		ct := res.Header.Get("Content-Type")
		switch {
		case c.stream && (res.StatusCode != http.StatusOK || !strings.HasPrefix(ct, "text/event-stream")):
			t.Errorf("Accept %q answered %d %s, want a stream", c.accept, res.StatusCode, ct)
		case !c.stream && (res.StatusCode != http.StatusAccepted || !strings.HasPrefix(ct, "application/json")):
			t.Errorf("Accept %q answered %d %s, want 202 JSON", c.accept, res.StatusCode, ct)
		}
		res.Body.Close()
	}
	// The same for a log that can be followed.
	if res := request(t, http.MethodGet, base+"/v1/sessions/accept-0/logs", "", "Accept", "text/event-stream;q=0, text/plain"); !strings.HasPrefix(res.Header.Get("Content-Type"), "text/plain") {
		t.Errorf("logs with the stream refused answered %s", res.Header.Get("Content-Type"))
	}
}

// TestReplayOfAPrunedRunAnswersInsteadOfHanging: replaying a request whose
// run's events retention has removed is told so; it gets no stream that
// would never end.
func TestReplayOfAPrunedRunAnswersInsteadOfHanging(t *testing.T) {
	var ahead atomic.Int64
	base := serve(t, engine.Config{
		EventRetention: time.Hour, PruneInterval: 20 * time.Millisecond,
		Now: func() time.Time { return time.Now().Add(time.Duration(ahead.Load())) },
	})
	body := input("pruned", "r1", "hello")
	res := request(t, http.MethodPost, base+"/v1/sessions", body, "Accept", "text/event-stream", "Idempotency-Key", "k1")
	if raw, _ := io.ReadAll(res.Body); !strings.Contains(string(raw), "RUN_FINISHED") {
		t.Fatalf("the run: %s", raw)
	}
	request(t, http.MethodPost, base+"/v1/sessions/pruned/close", "")
	ahead.Store(int64(2 * time.Hour))
	deadline := time.Now().Add(5 * time.Second)
	for {
		// A cursor into what was pruned is refused before any stream opens.
		res := request(t, http.MethodGet, base+"/v1/sessions/pruned/events?afterSeq=1", "")
		res.Body.Close()
		if res.StatusCode == http.StatusGone {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the session's events were not pruned")
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, key := range []string{"k1", ""} {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/sessions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Accept", "text/event-stream")
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(res.Body)
		res.Body.Close()
		cancel()
		if err != nil {
			t.Fatalf("the replay (key %q) did not end: %v after %q", key, err, raw)
		}
		if res.StatusCode != http.StatusGone || !strings.Contains(string(raw), api.CodeCursorExpired) || !strings.Contains(string(raw), "prunedThroughSeq") {
			t.Fatalf("the replay (key %q) answered %d %s", key, res.StatusCode, raw)
		}
	}
	// As JSON the replay still names the run.
	res = request(t, http.MethodPost, base+"/v1/sessions", body, "Idempotency-Key", "k1")
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("the replay as JSON answered %d", res.StatusCode)
	}
}

// TestContentPartsAreCheckedAndNormalized: a malformed content part is
// refused before anything is stored or streamed, and of a well-formed one
// only what AG-UI 1.0 defines reaches the history, the echoed input and
// the agent.
func TestContentPartsAreCheckedAndNormalized(t *testing.T) {
	base := serve(t, engine.Config{})
	parts := func(thread, list string) string {
		return `{"threadId":"` + thread + `","runId":"r1","messages":[{"id":"u1","role":"user","content":[` + list + `]}]}`
	}
	for _, part := range []string{
		`{"type":"text"}`,
		`{"type":"text","text":5}`,
		`{"type":"image"}`,
		`{"type":"image","source":{"type":"data","value":"AAAA"}}`,
	} {
		for _, accept := range []string{"text/event-stream", "application/json"} {
			res := request(t, http.MethodPost, base+"/v1/sessions", parts("bad", part), "Accept", accept)
			wantError(t, res, http.StatusUnprocessableEntity, api.CodeInvalidInput)
		}
	}
	if res := request(t, http.MethodGet, base+"/v1/sessions/bad", ""); res.StatusCode != http.StatusNotFound {
		t.Fatalf("a refused request left a session behind: %d", res.StatusCode)
	}

	body := parts("parts", `{"type":"text","text":"hello","strayMember":{"a":1}},{"type":"strayPart","text":"x"}`)
	res := request(t, http.MethodPost, base+"/v1/sessions", body, "Accept", "text/event-stream")
	if raw, _ := io.ReadAll(res.Body); res.StatusCode != http.StatusOK || !strings.Contains(string(raw), "RUN_FINISHED") {
		t.Fatalf("the run: %d %s", res.StatusCode, raw)
	}
	res = request(t, http.MethodGet, base+"/v1/sessions/parts/messages", "")
	history, _ := io.ReadAll(res.Body)
	if !strings.Contains(string(history), `"content":[{"type":"text","text":"hello"}]`) {
		t.Fatalf("the history is %s", history)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v1/sessions/parts/events?afterSeq=0", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	replay, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Body.Close()
	next, echoed := lines(t, replay), ""
	for line := next(); !strings.Contains(line, "RUN_FINISHED"); line = next() {
		if strings.Contains(line, "RUN_STARTED") {
			echoed = line
		}
		if strings.Contains(line, "stray") {
			t.Fatalf("the replay has what was to be left out: %s", line)
		}
	}
	if !strings.Contains(echoed, `"content":[{"type":"text","text":"hello"}]`) {
		t.Fatalf("the echoed input is %s", echoed)
	}
	// The same body again is the same request, whatever was left out of it.
	res = request(t, http.MethodPost, base+"/v1/sessions", body)
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("the replay answered %d", res.StatusCode)
	}
}

type fakeHarnessAPI struct {
	listFn     func(context.Context) (api.HarnessList, error)
	loginFn    func(context.Context, string, api.HarnessLoginRequest) (int, api.HarnessLoginResponse, error)
	completeFn func(context.Context, string, string, api.HarnessLoginCompleteRequest) (api.HarnessLoginResponse, error)
	logoutFn   func(context.Context, string) error
	refreshFn  func(context.Context, string) (api.Harness, error)
}

func (f *fakeHarnessAPI) List(ctx context.Context) (api.HarnessList, error) { return f.listFn(ctx) }
func (f *fakeHarnessAPI) Login(ctx context.Context, h string, r api.HarnessLoginRequest) (int, api.HarnessLoginResponse, error) {
	return f.loginFn(ctx, h, r)
}
func (f *fakeHarnessAPI) CompleteLogin(ctx context.Context, h, id string, r api.HarnessLoginCompleteRequest) (api.HarnessLoginResponse, error) {
	return f.completeFn(ctx, h, id, r)
}
func (f *fakeHarnessAPI) Logout(ctx context.Context, h string) error { return f.logoutFn(ctx, h) }
func (f *fakeHarnessAPI) RefreshModels(ctx context.Context, h string) (api.Harness, error) {
	return f.refreshFn(ctx, h)
}

func TestHarnessesEndpointsGatingAndResponses(t *testing.T) {
	// Disabled by default -> 501 CAPABILITY_UNSUPPORTED.
	base := serve(t, engine.Config{})
	for _, tc := range []struct {
		method, path, body string
	}{
		{http.MethodGet, "/v1/harnesses", ""},
		{http.MethodPost, "/v1/harnesses/claude/login", `{"method":"api_key","apiKey":"sk-1"}`},
		{http.MethodPost, "/v1/harnesses/claude/login/login_1/complete", `{"code":"c1"}`},
		{http.MethodDelete, "/v1/harnesses/claude/auth", ""},
		{http.MethodPost, "/v1/harnesses/claude/models/refresh", ""},
	} {
		res := request(t, tc.method, base+tc.path, tc.body)
		wantError(t, res, http.StatusNotImplemented, api.CodeCapabilityUnsupported)
	}

	// Enabled via server.Harnesses + capabilities.Harnesses.
	model := "claude-sonnet-4"
	svc := &fakeHarnessAPI{
		listFn: func(context.Context) (api.HarnessList, error) {
			return api.HarnessList{Items: []api.Harness{{
				Harness: "claude", Status: api.HarnessAuthStatusAuthenticated,
				AuthMethods:  []api.HarnessAuthMethod{api.HarnessAuthMethodApiKey},
				DefaultModel: &model,
				Models:       []api.HarnessModel{{ModelID: model, Name: "Sonnet 4"}},
			}}}, nil
		},
		loginFn: func(_ context.Context, h string, r api.HarnessLoginRequest) (int, api.HarnessLoginResponse, error) {
			if r.Method == api.HarnessAuthMethodOauth {
				return http.StatusAccepted, api.HarnessLoginResponse{Status: api.HarnessLoginStatusPending, LoginID: "login_1", AuthURL: "https://example.com"}, nil
			}
			return http.StatusOK, api.HarnessLoginResponse{Status: api.HarnessLoginStatusAuthenticated}, nil
		},
		completeFn: func(_ context.Context, _, id string, _ api.HarnessLoginCompleteRequest) (api.HarnessLoginResponse, error) {
			if id == "expired" {
				return api.HarnessLoginResponse{}, engine.Errorf(http.StatusGone, "LOGIN_EXPIRED", "expired")
			}
			return api.HarnessLoginResponse{Status: api.HarnessLoginStatusAuthenticated}, nil
		},
		logoutFn: func(context.Context, string) error { return nil },
		refreshFn: func(_ context.Context, h string) (api.Harness, error) {
			return api.Harness{Harness: h, Status: api.HarnessAuthStatusAuthenticated, Models: []api.HarnessModel{{ModelID: model, Name: "Sonnet 4"}}}, nil
		},
	}

	a := app.New(app.Config{Token: token, Engine: engine.Config{Capabilities: engine.Capabilities{Harnesses: true}}})
	srv := httptest.NewServer((&httpapi.Server{Engine: a.Engine, Token: token, Backend: "tars", Version: "test", Harnesses: svc}).Handler())
	defer func() {
		srv.CloseClientConnections()
		srv.Close()
		a.Close()
	}()

	res := request(t, http.MethodGet, srv.URL+"/v1/harnesses", "")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/harnesses = %d", res.StatusCode)
	}

	res = request(t, http.MethodPost, srv.URL+"/v1/harnesses/claude/login", `not-json`)
	wantError(t, res, http.StatusBadRequest, api.CodeInvalidInput)

	res = request(t, http.MethodPost, srv.URL+"/v1/harnesses/claude/login", `{"method":"api_key","apiKey":"sk-1"}`)
	if res.StatusCode != http.StatusOK || res.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("direct login status=%d cache-control=%q", res.StatusCode, res.Header.Get("Cache-Control"))
	}

	res = request(t, http.MethodPost, srv.URL+"/v1/harnesses/claude/login", `{"method":"oauth"}`)
	if res.StatusCode != http.StatusAccepted || res.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("oauth login status=%d cache-control=%q", res.StatusCode, res.Header.Get("Cache-Control"))
	}

	res = request(t, http.MethodPost, srv.URL+"/v1/harnesses/claude/login/login_1/complete", `{"code":"c1"}`)
	if res.StatusCode != http.StatusOK || res.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("oauth complete status=%d cache-control=%q", res.StatusCode, res.Header.Get("Cache-Control"))
	}

	res = request(t, http.MethodPost, srv.URL+"/v1/harnesses/claude/login/expired/complete", `{"code":"c1"}`)
	wantError(t, res, http.StatusGone, "LOGIN_EXPIRED")

	res = request(t, http.MethodDelete, srv.URL+"/v1/harnesses/claude/auth", "")
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("logout status=%d", res.StatusCode)
	}

	res = request(t, http.MethodPost, srv.URL+"/v1/harnesses/claude/models/refresh", "")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("refresh status=%d", res.StatusCode)
	}
}
