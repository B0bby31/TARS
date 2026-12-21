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
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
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
