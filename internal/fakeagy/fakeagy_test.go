package fakeagy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/hands"
	"github.com/b0bby31/tars/internal/orchestrator"
	"github.com/b0bby31/tars/pkg/contract"
)

const (
	testSandboxID = "sb-e2e-1"
	testSandboxNS = "agent-sandboxes"
)

// handsEnv runs the real tars-hands MCP handler behind a fake sandbox-router
// that requires the X-Sandbox-* routing headers, and a $HOME seeded the way
// tars-brain-runner seed-home leaves it.
type handsEnv struct {
	home     string
	repoDir  string
	settings string

	mu          sync.Mutex
	badRequests []string
}

func newHandsEnv(t *testing.T) *handsEnv {
	t.Helper()
	root := t.TempDir()
	ws := filepath.Join(root, "workspace")
	repo := filepath.Join(ws, "repo")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := hands.Config{
		WorkspaceRoot:         ws,
		RepoDir:               repo,
		MCPPath:               "/mcp",
		CommandTimeoutSeconds: 30,
		MaxOutputBytes:        65536,
	}
	tools, err := hands.NewTools(cfg)
	if err != nil {
		t.Fatal(err)
	}

	env := &handsEnv{home: filepath.Join(root, "home"), repoDir: repo}
	handsHandler := hands.NewHTTPHandler(cfg, tools)
	router := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sandbox-ID") != testSandboxID ||
			r.Header.Get("X-Sandbox-Namespace") != testSandboxNS ||
			r.Header.Get("X-Sandbox-Port") != "8000" {
			env.mu.Lock()
			env.badRequests = append(env.badRequests, r.Method+" "+r.URL.Path)
			env.mu.Unlock()
			http.Error(w, "missing sandbox routing headers", http.StatusBadRequest)
			return
		}
		handsHandler.ServeHTTP(w, r)
	})
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)

	mcpCfg := orchestrator.BuildMCPConfig(srv.URL, testSandboxID, testSandboxNS, 8000, "mcp")
	writeJSON(t, filepath.Join(env.home, ".gemini", "config", contract.MCPConfigFile), mcpCfg)
	writeFile(t, filepath.Join(env.home, ".gemini", "GEMINI.md"), "# policy\n")
	env.settings = filepath.Join(root, "settings.json")
	writeFile(t, env.settings, `{"disableSlashCommands": true}`)

	t.Cleanup(func() {
		env.mu.Lock()
		defer env.mu.Unlock()
		if len(env.badRequests) > 0 {
			t.Errorf("requests without sandbox routing headers: %v", env.badRequests)
		}
	})
	return env
}

func (e *handsEnv) getenv(key string) string {
	if key == "HOME" {
		return e.home
	}
	return ""
}

// argv mirrors tars-brain-runner buildAgyArgs with every optional flag set,
// wrapping the script the way the orchestrator wraps a task prompt.
func (e *handsEnv) argv(s Script) []string {
	prompt := orchestrator.BuildTaskInstruction(s.Prompt(), "tars", "abc123", "/workspace/repo")
	return []string{
		"-p", prompt,
		"--settings", e.settings,
		"--disable-slash-commands",
		"--model", "fake-model",
		"--effort", "high",
		"--output-format", "json",
		"--print-timeout", "60s",
		"--log-file", "/tmp/agy.log",
	}
}

func (e *handsEnv) run(t *testing.T, ctx context.Context, s Script) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := Main(ctx, e.argv(s), e.getenv, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestScriptSurvivesTaskInstructionWrapping(t *testing.T) {
	want := Script{
		Steps:    []Step{Log("hi, with commas, and \"quotes\""), Sleep(time.Second), Call("list_files", nil)},
		Result:   json.RawMessage(`{"ok":true}`),
		ExitCode: 3,
	}
	prompt := orchestrator.BuildTaskInstruction("prefix "+want.Prompt()+" suffix", "tars", "id1", "")

	got, err := ExtractScript(prompt)
	if err != nil {
		t.Fatalf("ExtractScript: %v", err)
	}
	gotJSON, _ := json.Marshal(got)
	wantJSON, _ := json.Marshal(want)
	if !bytes.Equal(gotJSON, wantJSON) {
		t.Fatalf("script mismatch\n got: %s\nwant: %s", gotJSON, wantJSON)
	}
}

func TestExtractScriptErrors(t *testing.T) {
	if _, err := ExtractScript("no marker here"); !errors.Is(err, ErrNoScript) {
		t.Fatalf("want ErrNoScript, got %v", err)
	}
	bad := Script{Steps: []Step{{Op: "teleport"}}}
	if _, err := ExtractScript(bad.Prompt()); err == nil || !strings.Contains(err.Error(), "unknown op") {
		t.Fatalf("want unknown op error, got %v", err)
	}
}

func TestParseArgsRejectsDrift(t *testing.T) {
	if _, err := ParseArgs([]string{"-p", "x", "--brand-new-flag", "y"}); err == nil {
		t.Fatal("expected unknown flag to be rejected")
	}
	if _, err := ParseArgs([]string{"-p", "x", "stray"}); err == nil {
		t.Fatal("expected positional argument to be rejected")
	}
	if _, err := ParseArgs([]string{"--settings", "/app/settings.json"}); err == nil {
		t.Fatal("expected missing -p to be rejected")
	}
}

func TestMainDrivesHandsOverMCP(t *testing.T) {
	env := newHandsEnv(t)
	s := Script{Steps: []Step{
		ListTools("run_command", "read_file", "write_file", "edit_file", "list_files", "search_files"),
		Log("starting"),
		Call("write_file", map[string]any{"path": "repo/hello.txt", "content": "hello hands\n"}),
		Call("edit_file", map[string]any{"path": "repo/hello.txt", "target": "hands", "replacement": "e2e"}),
		{Op: OpCall, Tool: "read_file", Args: map[string]any{"path": "repo/hello.txt"}, ExpectContains: "hello e2e", Print: true},
		{Op: OpCall, Tool: "read_file", Args: map[string]any{"path": "../../etc/passwd"}, ExpectError: true},
		Raw([]byte("nul\x00byte\n")),
	}, Result: json.RawMessage(`{ "status": "done" }`)}

	code, stdout, stderr := env.run(t, context.Background(), s)
	if code != 0 {
		t.Fatalf("exit %d, stderr: %s", code, stderr)
	}
	// read_file numbers lines; Print appends a newline to the tool's text.
	want := "starting\n1: hello e2e\nnul\x00byte\n{\"status\":\"done\"}\n"
	if stdout != want {
		t.Fatalf("stdout = %q, want %q", stdout, want)
	}
	got, err := os.ReadFile(filepath.Join(env.repoDir, "hello.txt"))
	if err != nil || string(got) != "hello e2e\n" {
		t.Fatalf("workspace file = %q, %v", got, err)
	}
}

func TestMainResultOnlyOutputIsPureJSON(t *testing.T) {
	env := newHandsEnv(t)
	code, stdout, _ := env.run(t, context.Background(), Script{
		Steps:  []Step{Call("list_files", nil)},
		Result: json.RawMessage(`{"pr_url":"https://example.invalid/pr/1"}`),
	})
	if code != 0 {
		t.Fatalf("exit %d", code)
	}
	if !json.Valid([]byte(strings.TrimSpace(stdout))) {
		t.Fatalf("stdout is not a single JSON value: %q", stdout)
	}
}

func TestMainExitCodes(t *testing.T) {
	env := newHandsEnv(t)

	t.Run("script exit code", func(t *testing.T) {
		code, _, _ := env.run(t, context.Background(), Script{Steps: []Step{Log("x")}, ExitCode: 7})
		if code != 7 {
			t.Fatalf("exit %d, want 7", code)
		}
	})

	t.Run("unexpected tool error", func(t *testing.T) {
		code, _, stderr := env.run(t, context.Background(), Script{Steps: []Step{
			Call("read_file", map[string]any{"path": "repo/missing.txt"}),
		}})
		if code != ExitStepFailed || !strings.Contains(stderr, "step 0 (call sandbox/read_file)") {
			t.Fatalf("exit %d, stderr %q", code, stderr)
		}
	})

	t.Run("unknown server", func(t *testing.T) {
		code, _, stderr := env.run(t, context.Background(), Script{Steps: []Step{
			{Op: OpCall, Server: "nope", Tool: "list_files"},
		}})
		if code != ExitStepFailed || !strings.Contains(stderr, `"nope" not in mcp_config.json`) {
			t.Fatalf("exit %d, stderr %q", code, stderr)
		}
	})

	t.Run("interrupted", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(100*time.Millisecond, cancel)
		start := time.Now()
		code, _, _ := env.run(t, ctx, Script{Steps: []Step{Sleep(time.Minute)}})
		if code != ExitInterrupted || time.Since(start) > 10*time.Second {
			t.Fatalf("exit %d after %s", code, time.Since(start))
		}
	})

	t.Run("print timeout", func(t *testing.T) {
		argv := env.argv(Script{Steps: []Step{Sleep(time.Minute)}})
		argv[len(argv)-3] = "100ms" // --print-timeout value
		var stdout, stderr bytes.Buffer
		code := Main(context.Background(), argv, env.getenv, &stdout, &stderr)
		if code != ExitTimeout {
			t.Fatalf("exit %d, stderr %q", code, stderr.String())
		}
	})

	t.Run("bad argv", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		if code := Main(context.Background(), []string{"--nope"}, env.getenv, &stdout, &stderr); code != ExitUsage {
			t.Fatalf("exit %d", code)
		}
	})
}

func TestMainRequiresSeededHome(t *testing.T) {
	env := newHandsEnv(t)
	if err := os.Remove(filepath.Join(env.home, ".gemini", "config", contract.MCPConfigFile)); err != nil {
		t.Fatal(err)
	}
	code, _, stderr := env.run(t, context.Background(), Script{})
	if code != ExitStepFailed || !strings.Contains(stderr, "seeded home") {
		t.Fatalf("exit %d, stderr %q", code, stderr)
	}
}

func TestMainWithoutScriptListsTools(t *testing.T) {
	env := newHandsEnv(t)
	var stdout, stderr bytes.Buffer
	code := Main(context.Background(), []string{"-p", "fix the bug please"}, env.getenv, &stdout, &stderr)
	if code != 0 || !strings.HasPrefix(stdout.String(), "tools[sandbox]: ") || !strings.Contains(stdout.String(), "write_file") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
	}
}

func writeJSON(t *testing.T, path string, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, string(raw))
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}
