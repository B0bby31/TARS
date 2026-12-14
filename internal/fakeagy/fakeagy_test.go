package fakeagy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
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

	// flaky serves MCP normally but fails every tools/call with 502, like a
	// sandbox-router that lost its backend after the session was set up.
	flaky := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if bytes.Contains(body, []byte(`"tools/call"`)) {
			http.Error(w, "upstream unavailable", http.StatusBadGateway)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		handsHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(flaky.Close)

	mcpCfg := orchestrator.BuildMCPConfig(srv.URL, testSandboxID, testSandboxNS, 8000, "mcp")
	mcpCfg.MCPServers["flaky"] = contract.MCPServer{ServerURL: flaky.URL + "/mcp"}
	writeJSON(t, filepath.Join(env.home, ".gemini", "config", contract.MCPConfigFile), mcpCfg)
	seedHome(t, env.home)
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
	return e.runArgv(ctx, e.argv(s))
}

func (e *handsEnv) runArgv(ctx context.Context, argv []string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := Main(ctx, argv, e.getenv, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

// seedHome writes the files tars-brain-runner seed-home leaves besides mcp_config.json.
func seedHome(t *testing.T, home string) {
	t.Helper()
	writeFile(t, filepath.Join(home, ".gemini", "GEMINI.md"), "# policy\n")
	agyCli := filepath.Join(home, ".gemini", "antigravity-cli")
	writeFile(t, filepath.Join(agyCli, "settings.json"), `{"disableSlashCommands": true}`)
	mcpCache := filepath.Join(agyCli, "mcp")
	if err := os.MkdirAll(mcpCache, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(mcpCache, 0o500); err != nil {
		t.Fatal(err)
	}
}

// withFlag returns a copy of argv with the value after name replaced (or removed with name when drop).
func withFlag(t *testing.T, argv []string, name, value string, drop bool) []string {
	t.Helper()
	out := slices.Clone(argv)
	for i, a := range out {
		if a != name {
			continue
		}
		if drop {
			if i+1 < len(out) && !strings.HasPrefix(out[i+1], "-") {
				return slices.Delete(out, i, i+2)
			}
			return slices.Delete(out, i, i+1)
		}
		out[i+1] = value
		return out
	}
	t.Fatalf("flag %s not in argv %q", name, argv)
	return nil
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
		{Op: OpCall, Tool: "read_file", Args: map[string]any{"path": "../../etc/passwd"}, ExpectError: true, ExpectContains: "outside workspace"},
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
		argv := withFlag(t, env.argv(Script{Steps: []Step{Sleep(time.Minute)}}), "--print-timeout", "100ms", false)
		code, _, stderr := env.runArgv(context.Background(), argv)
		if code != ExitTimeout {
			t.Fatalf("exit %d, stderr %q", code, stderr)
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
	argv := withFlag(t, env.argv(Script{}), "-p", "fix the bug please", false)
	code := Main(context.Background(), argv, env.getenv, &stdout, &stderr)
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

func TestExtractScriptRejectsMalformedMarkers(t *testing.T) {
	valid := Script{Steps: []Step{Log("x")}}.Prompt()
	for name, prompt := range map[string]string{
		"empty at end":          "implement: " + ScriptMarker,
		"empty before space":    ScriptMarker + " and more",
		"padding only":          ScriptMarker + "===",
		"standard base64 +":     ScriptMarker + "eyJzdGVw+cyI6W119",
		"standard base64 /":     ScriptMarker + "eyJzdGVw/cyI6W119",
		"padded":                valid + "==",
		"not base64 JSON":       ScriptMarker + "bm90IGpzb24",
		"truncated base64 JSON": valid[:len(valid)-3],
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ExtractScript(prompt)
			if err == nil || errors.Is(err, ErrNoScript) {
				t.Fatalf("want decode error, got %v", err)
			}
		})
	}
}

func TestScriptValidateErrors(t *testing.T) {
	for name, tc := range map[string]struct {
		script Script
		want   string
	}{
		"negative sleep":     {Script{Steps: []Step{{Op: OpSleep, Duration: "-1s"}}}, "must not be negative"},
		"bad sleep":          {Script{Steps: []Step{{Op: OpSleep, Duration: "soon"}}}, "invalid duration"},
		"bad raw base64":     {Script{Steps: []Step{{Op: OpRaw, Base64: "!!"}}}, "invalid base64"},
		"call without tool":  {Script{Steps: []Step{{Op: OpCall}}}, "tool must be set"},
		"missing op":         {Script{Steps: []Step{{}}}, "op must be set"},
		"invalid result":     {Script{Result: json.RawMessage(`{"a":`)}, "JSON object"},
		"non-object result":  {Script{Result: json.RawMessage(`[1,2]`)}, "JSON object"},
		"null result":        {Script{Result: json.RawMessage(`null`)}, "JSON object"},
		"exit code too high": {Script{ExitCode: 256}, "out of range"},
		"exit code negative": {Script{ExitCode: -1}, "out of range"},
	} {
		t.Run(name, func(t *testing.T) {
			err := tc.script.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error containing %q, got %v", tc.want, err)
			}
		})
	}
}

func TestParseArgsRequiresRunnerFlags(t *testing.T) {
	env := newHandsEnv(t)
	base := env.argv(Script{})
	if _, err := ParseArgs(base); err != nil {
		t.Fatalf("runner argv rejected: %v", err)
	}
	for name, argv := range map[string][]string{
		"missing -p":                       withFlag(t, base, "-p", "", true),
		"empty -p":                         withFlag(t, base, "-p", "  ", false),
		"missing --settings":               withFlag(t, base, "--settings", "", true),
		"missing --disable-slash-commands": withFlag(t, base, "--disable-slash-commands", "", true),
		"negative --print-timeout":         withFlag(t, base, "--print-timeout", "-5s", false),
		"slash commands explicitly false":  append(withFlag(t, base, "--disable-slash-commands", "", true), "--disable-slash-commands=false"),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseArgs(argv); err == nil {
				t.Fatalf("argv accepted: %q", argv)
			}
		})
	}
}

func TestMainStepExpectationFailures(t *testing.T) {
	env := newHandsEnv(t)
	for name, tc := range map[string]struct {
		step Step
		want string
	}{
		"expect_error but tool succeeds": {
			Step{Op: OpCall, Tool: "list_files", ExpectError: true}, "expected tool error",
		},
		"expect_contains mismatch": {
			Step{Op: OpCall, Tool: "list_files", ExpectContains: "no-such-file.txt"}, "does not contain",
		},
		"expect_tools missing": {
			ListTools("write_file", "teleport"), "missing tools [teleport]",
		},
		"unknown tool is an expected server error": {
			Step{Op: OpCall, Tool: "teleport", ExpectError: true, ExpectContains: "teleport"}, "",
		},
		"router 502 does not satisfy expect_error": {
			Step{Op: OpCall, Server: "flaky", Tool: "list_files", ExpectError: true}, "transport error",
		},
	} {
		t.Run(name, func(t *testing.T) {
			code, _, stderr := env.run(t, context.Background(), Script{Steps: []Step{tc.step}})
			if tc.want == "" {
				if code != 0 {
					t.Fatalf("exit %d, stderr %q", code, stderr)
				}
				return
			}
			if code != ExitStepFailed || !strings.Contains(stderr, tc.want) {
				t.Fatalf("exit %d, want stderr containing %q, got %q", code, tc.want, stderr)
			}
		})
	}
}

func TestMainCancelledBeforeOutputDoesNotMaskInterrupt(t *testing.T) {
	env := newHandsEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	code, stdout, _ := env.run(t, ctx, Script{
		Steps:  []Step{Log("must not print"), Raw([]byte("nor this"))},
		Result: json.RawMessage(`{"ok":true}`),
	})
	if code != ExitInterrupted || stdout != "" {
		t.Fatalf("exit %d, stdout %q", code, stdout)
	}
}

func TestMainRejectsIncompleteSeededHome(t *testing.T) {
	for name, breakHome := range map[string]func(t *testing.T, home string){
		"empty GEMINI.md": func(t *testing.T, home string) {
			writeFile(t, filepath.Join(home, ".gemini", "GEMINI.md"), "")
		},
		"GEMINI.md is a directory": func(t *testing.T, home string) {
			p := filepath.Join(home, ".gemini", "GEMINI.md")
			if err := os.Remove(p); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(p, 0o700); err != nil {
				t.Fatal(err)
			}
		},
		"missing agy settings": func(t *testing.T, home string) {
			if err := os.Remove(filepath.Join(home, ".gemini", "antigravity-cli", "settings.json")); err != nil {
				t.Fatal(err)
			}
		},
		"writable mcp cache": func(t *testing.T, home string) {
			if err := os.Chmod(filepath.Join(home, ".gemini", "antigravity-cli", "mcp"), 0o700); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			env := newHandsEnv(t)
			breakHome(t, env.home)
			code, _, stderr := env.run(t, context.Background(), Script{})
			if code != ExitStepFailed || !strings.Contains(stderr, "seeded home") {
				t.Fatalf("exit %d, stderr %q", code, stderr)
			}
		})
	}
}

func TestMainJSONSchemaFlag(t *testing.T) {
	env := newHandsEnv(t)
	schemaPath := filepath.Join(filepath.Dir(env.settings), "output_schema.json")
	writeFile(t, schemaPath, `{"type":"object","properties":{"ok":{"type":"boolean"}}}`)

	validArgv := append(env.argv(Script{Result: json.RawMessage(`{"ok":true}`)}), "--json-schema", schemaPath)
	code, stdout, stderr := env.runArgv(context.Background(), validArgv)
	if code != 0 || strings.TrimSpace(stdout) != `{"ok":true}` {
		t.Fatalf("valid schema: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}

	if _, err := ParseArgs(append(env.argv(Script{}), "--json-schema", "  ")); err == nil {
		t.Fatal("accepted whitespace --json-schema")
	}

	missingArgv := append(env.argv(Script{}), "--json-schema", schemaPath+".missing")
	if code, _, stderr := env.runArgv(context.Background(), missingArgv); code != ExitStepFailed || !strings.Contains(stderr, "json-schema:") {
		t.Fatalf("missing schema: exit %d, stderr %q", code, stderr)
	}

	writeFile(t, schemaPath, `{not json`)
	if code, _, stderr := env.runArgv(context.Background(), validArgv); code != ExitStepFailed || !strings.Contains(stderr, "json-schema:") {
		t.Fatalf("invalid schema JSON: exit %d, stderr %q", code, stderr)
	}
}
