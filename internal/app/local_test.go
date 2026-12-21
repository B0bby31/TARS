package app_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/internal/relay"
	"github.com/b0bby31/tars/internal/stream"
	"github.com/b0bby31/tars/test/conformance"
)

// The test binary doubles as the relay and as the fake harness, so that the
// tests below run them as real processes without building anything.
const (
	roleRelay   = "tars-test-relay"
	roleHarness = "tars-test-harness"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case roleRelay:
			if err := relay.Main(os.Args[2:]); err != nil {
				fmt.Fprintln(os.Stderr, "relay:", err)
				os.Exit(1)
			}
			os.Exit(0)
		case roleHarness:
			err := fakeharness.Run(context.Background(), fakeharness.Options{
				In: os.Stdin, Out: os.Stdout, Log: os.Stderr, ExpectCwd: os.Getenv("TARS_WORKSPACE_DIR"),
			})
			if err != nil {
				fmt.Fprintln(os.Stderr, "harness:", err)
				os.Exit(1)
			}
			os.Exit(0)
		}
	}
	os.Exit(m.Run())
}

// startLocal runs a replica whose agents are relay and fake-harness
// processes, with its API and its internal listener.
func startLocal(t *testing.T) (*app.App, *httptest.Server) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	internal := httptest.NewUnstartedServer(nil)
	a := app.New(app.Config{
		Token: token, Engine: fast(), Stream: stream.Options{Keepalive: 100 * time.Millisecond},
		Local: &app.LocalAgents{
			Runner: []string{self, roleRelay}, Harness: []string{self, roleHarness},
			AttachURL: "ws://" + internal.Listener.Addr().String() + relay.AttachPath, Root: t.TempDir(),
		},
	})
	internal.Config.Handler = a.Internal
	internal.Start()
	a.Start()
	srv := httptest.NewServer(a.Handler)
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
		a.Close()
		internal.CloseClientConnections()
		internal.Close()
	})
	return a, srv
}

// TestConformanceLocalProcesses runs the contract suite with every agent a
// fake harness process behind a relay process and the attach listener.
func TestConformanceLocalProcesses(t *testing.T) {
	_, srv := startLocal(t)
	t.Run("suite", func(t *testing.T) {
		conformance.Run(t, conformance.Config{BaseURL: srv.URL, Token: token, Scripted: true, Patience: 15 * time.Second})
	})
}

// TestHarnessProcessDies: a harness that exits mid-run fails the run with
// AGENT_LOST, and its processes and workspace are cleaned up.
func TestHarnessProcessDies(t *testing.T) {
	_, srv := startLocal(t)
	r := &replica{srv: srv}
	res := r.call(t, http.MethodPost, "/v1/sessions", prompt("s-crash", "r1", "m1",
		fakeharness.Step{Say: "half a"}, fakeharness.Step{Crash: true}), "Accept", "text/event-stream")
	fs, _ := frames(t, res, nil)
	res.Body.Close()
	last := fs[len(fs)-1]
	if last.typ != "RUN_ERROR" || last.data["code"] != "AGENT_LOST" {
		t.Fatalf("the run ended with %v", last.data)
	}
	if !strings.Contains(textOf(fs), "half a") {
		t.Fatalf("output before the crash was lost: %q", textOf(fs))
	}
	eventually(t, "the session to fail", func() bool { return r.get(t, "/v1/sessions/s-crash")["status"] == "error" })
}

// TestAttachNeedsItsCredential: the attach endpoint refuses a connection
// that does not carry a relay's credential.
func TestAttachNeedsItsCredential(t *testing.T) {
	a, _ := startLocal(t)
	for _, auth := range []string{"", "Bearer wrong", "Bearer " + token} {
		req := httptest.NewRequest(http.MethodGet, relay.AttachPath, nil)
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "websocket")
		req.Header.Set("Sec-WebSocket-Version", "13")
		req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		rec := httptest.NewRecorder()
		a.Internal.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("attach with %q answered %d", auth, rec.Code)
		}
	}
	// And the public API does not serve it at all.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, relay.AttachPath, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	a.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Errorf("the public API answered %d for the attach path", rec.Code)
	}
}
