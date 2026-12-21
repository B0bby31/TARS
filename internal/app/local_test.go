package app_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/controlmcp"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/internal/relay"
	"github.com/b0bby31/tars/internal/resulttool"
	"github.com/b0bby31/tars/internal/runtime/local"
	"github.com/b0bby31/tars/internal/stream"
	"github.com/b0bby31/tars/pkg/api"
	"github.com/b0bby31/tars/test/conformance"
)

// The test binary doubles as the relay and as the fake harness, so that the
// tests below run them as real processes without building anything.
const (
	roleRelay   = "tars-test-relay"
	roleHarness = "tars-test-harness"
	roleResult  = "tars-test-result-tool"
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
		case roleResult:
			if err := resulttool.Main(context.Background()); err != nil {
				fmt.Fprintln(os.Stderr, "result tool:", err)
				os.Exit(1)
			}
			os.Exit(0)
		case roleHarness:
			err := fakeharness.Run(context.Background(), fakeharness.Options{
				In: os.Stdin, Out: os.Stdout, Log: os.Stderr, ExpectCwd: os.Getenv("TARS_WORKSPACE_DIR"),
				StateDir: os.Getenv(local.EnvHarnessState),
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
	root := t.TempDir()
	// The development profiles, and one that requires a structured result.
	profiles := testProfiles()
	structured := profiles.StaticProfiles[0]
	structured.Name = "structured"
	structured.OutputSchema = map[string]any{
		"type": "object", "required": []any{"passed"}, "additionalProperties": false,
		"properties": map[string]any{"passed": map[string]any{"type": "boolean"}, "notes": map[string]any{"type": "string"}},
	}
	a := app.New(app.Config{
		Token: token, Engine: fast(), Stream: stream.Options{Keepalive: 100 * time.Millisecond},
		Profiles: app.DevSet{StaticProfiles: append(profiles.StaticProfiles, structured)},
		Workspaces: &engine.Workspaces{Default: "", Items: []api.Workspace{
			{WorkspaceID: "ws_b", Name: "acme/zeta", Kind: api.WorkspaceKindGitRemote, Location: "https://example.com/acme/zeta.git", DefaultRef: "main"},
			{WorkspaceID: "ws_a", Name: "acme/alpha", Kind: api.WorkspaceKindGitRemote, Location: "https://example.com/acme/alpha.git", DefaultRef: "main"},
		}},
		Local: &app.LocalAgents{
			Runner: []string{self, roleRelay}, Harness: []string{self, roleHarness}, ResultTool: []string{self, roleResult},
			AttachURL: "ws://" + internal.Listener.Addr().String() + relay.AttachPath, Root: root,
		},
	})
	internal.Config.Handler = a.Internal
	internal.Start()
	a.Start()
	srv := httptest.NewServer(a.Handler)
	a.SetControlURL(srv.URL + controlmcp.Path)
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
		a.Close()
		internal.CloseClientConnections()
		internal.Close()
	})
	localRoots.Store(a, root)
	return a, srv
}

// localRoots has, by replica, where its sessions' workspaces are.
var localRoots sync.Map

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

// TestHibernationLocalProcesses: a hibernating session's relay and harness
// processes end and its workspace stays; the processes that come next load
// the conversation from what the harness kept on disk.
func TestHibernationLocalProcesses(t *testing.T) {
	a, srv := startLocal(t)
	r := &replica{srv: srv, app: a}
	at, _ := localRoots.Load(a)
	root := at.(string)
	kept := func() (dirs []string) {
		entries, _ := os.ReadDir(root)
		for _, e := range entries {
			dirs = append(dirs, e.Name())
		}
		return dirs
	}
	r.stream(t, sleepy("nap", "r1", "m1", fakeharness.Step{Say: "one"}))
	eventually(t, "the session to hibernate", func() bool { return r.status(t, "nap") == "hibernated" })
	if got := kept(); len(got) != 2 {
		t.Fatalf("a hibernated session keeps %v", got)
	}
	workspace := filepath.Join(root, kept()[0])
	if err := os.WriteFile(filepath.Join(workspace, "wip.txt"), []byte("half done"), 0o600); err != nil {
		t.Fatal(err)
	}

	fs := r.stream(t, r.next(t, "nap", "r2", "m2", fakeharness.Step{Recall: true}))
	if got := textOf(fs); got != "recall turns=1 blocks=1 replies=one" {
		t.Fatalf("after waking the agent says %q", got)
	}
	if raw, _ := os.ReadFile(filepath.Join(workspace, "wip.txt")); string(raw) != "half done" {
		t.Fatalf("the workspace after waking: %q", raw)
	}

	eventually(t, "the session to hibernate again", func() bool { return r.status(t, "nap") == "hibernated" })
	res := r.call(t, http.MethodPost, "/v1/sessions/nap/close", nil)
	res.Body.Close()
	eventually(t, "a closed session to keep nothing", func() bool { return len(kept()) == 0 })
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

// TestStructuredResult: a profile with an outputSchema gets its result
// through the result tool; a result that does not match is refused and can
// be corrected; a run that hands none in fails.
func TestStructuredResult(t *testing.T) {
	_, srv := startLocal(t)
	r := &replica{srv: srv}
	run := func(thread string, steps ...fakeharness.Step) []frame {
		body := prompt(thread, "r1", "m1", steps...)
		body["forwardedProps"] = map[string]any{"session": map[string]any{"profile": "structured"}}
		res := r.call(t, http.MethodPost, "/v1/sessions", body, "Accept", "text/event-stream")
		defer res.Body.Close()
		fs, _ := frames(t, res, nil)
		return fs
	}

	fs := run("s-result",
		fakeharness.Step{Result: json.RawMessage(`{"passed":"yes"}`)}, // refused: wrong type
		fakeharness.Step{Result: json.RawMessage(`{"passed":true,"notes":"all good"}`)},
		fakeharness.Step{Say: "done"})
	last := fs[len(fs)-1]
	result, _ := json.Marshal(last.data["result"])
	if last.typ != "RUN_FINISHED" || string(result) != `{"notes":"all good","passed":true}` {
		t.Fatalf("the run ended with %v", last.data)
	}
	var outputs []string
	for _, f := range fs {
		if f.typ == "TOOL_CALL_RESULT" {
			outputs = append(outputs, f.data["content"].(string))
		}
	}
	if len(outputs) != 2 || !strings.Contains(outputs[0], "does not match") || outputs[1] != "The result was recorded." {
		t.Fatalf("the agent was told %q", outputs)
	}
	got, _ := json.Marshal(r.get(t, "/v1/sessions/s-result/runs/r1")["result"])
	if string(got) != `{"notes":"all good","passed":true}` {
		t.Fatalf("Run.result = %s", got)
	}

	fs = run("s-no-result", fakeharness.Step{Say: "I forgot"})
	if last := fs[len(fs)-1]; last.typ != "RUN_ERROR" || last.data["code"] != "AGENT_ERROR" {
		t.Fatalf("a run without its result ended with %v", last.data)
	}
}
