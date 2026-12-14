package hands

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestMatchProtected(t *testing.T) {
	for _, tc := range []struct {
		pattern, rel string
		want         bool
	}{
		{".github/workflows/**", ".github/workflows/ci.yml", true},
		{".github/workflows/**", ".github/workflows/nested/x.yml", true},
		{".github/workflows/**", ".github/dependabot.yml", false},
		{".github/workflows", ".github/workflows/ci.yml", true}, // directory protects contents
		{".git/**", ".git/config", true},
		{".git/**", ".gitignore", false},
		{".git", ".git/config", true}, // AlwaysProtectedPaths: any depth
		{".git", "vendor/lib/.git/hooks/pre-commit", true},
		{".git", ".gitignore", false},
		{".git", ".github/workflows/ci.yml", false},
		{"*.pem", "certs/server.pem", true}, // no slash: any depth
		{"*.pem", "server.pem", true},
		{"*.pem", "server.pem.txt", false},
		{".env", "app/.env", true},
		{"deploy/**/secrets.yaml", "deploy/secrets.yaml", true}, // ** matches zero segments
		{"deploy/**/secrets.yaml", "deploy/a/b/secrets.yaml", true},
		{"deploy/**/secrets.yaml", "other/deploy/secrets.yaml", false}, // anchored
		{"src/*.go", "src/main.go", true},
		{"src/*.go", "src/pkg/main.go", false},
	} {
		if got := matchProtected(tc.pattern, tc.rel); got != tc.want {
			t.Errorf("matchProtected(%q, %q) = %v, want %v", tc.pattern, tc.rel, got, tc.want)
		}
	}
}

func TestLoadConfigGuardrails(t *testing.T) {
	env := func(kv map[string]string) func(string) string {
		return func(k string) string { return kv[k] }
	}

	cfg, err := LoadConfig(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ReadOnly || !slices.Equal(cfg.ProtectedPaths, AlwaysProtectedPaths) {
		t.Fatalf("defaults: read_only=%v protected=%v", cfg.ReadOnly, cfg.ProtectedPaths)
	}

	cfg, err = LoadConfig(env(map[string]string{
		"HANDS_READ_ONLY": "TRUE",
		"PROTECTED_PATHS": " .github/workflows/** , /deploy/secrets/ ,, .git/** ",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.ReadOnly {
		t.Fatal("HANDS_READ_ONLY=TRUE not honored")
	}
	if want := []string{".github/workflows/**", "deploy/secrets", ".git/**", ".git"}; !slices.Equal(cfg.ProtectedPaths, want) {
		t.Fatalf("protected = %v, want %v", cfg.ProtectedPaths, want)
	}

	for name, kv := range map[string]map[string]string{
		"typo in read-only flag": {"HANDS_READ_ONLY": "ture"},
		"bad glob":               {"PROTECTED_PATHS": "src/[a-"},
		"partial double star":    {"PROTECTED_PATHS": "src/a**"},
		"leading dot segment":    {"PROTECTED_PATHS": "./.github/workflows/**"},
		"dot-dot segment":        {"PROTECTED_PATHS": "deploy/../secrets"},
		"bare slash":             {"PROTECTED_PATHS": "/"},
	} {
		if _, err := LoadConfig(env(kv)); err == nil {
			t.Errorf("%s: expected config error", name)
		}
	}
}

func newGuardedTools(t *testing.T, readOnly bool, protected ...string) (*Tools, string) {
	t.Helper()
	ws := filepath.Join(t.TempDir(), "workspace")
	repo := filepath.Join(ws, "repo")
	for _, d := range []string{repo, filepath.Join(repo, ".git"), filepath.Join(repo, ".github", "workflows")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for path, content := range map[string]string{
		"README.md":                "hello\n",
		".git/config":              "[core]\n",
		".github/workflows/ci.yml": "on: push\n",
	} {
		if err := os.WriteFile(filepath.Join(repo, path), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	tools, err := NewTools(Config{
		WorkspaceRoot:         ws,
		RepoDir:               repo,
		CommandTimeoutSeconds: 30,
		MaxOutputBytes:        65536,
		ReadOnly:              readOnly,
		ProtectedPaths:        protected,
	})
	if err != nil {
		t.Fatal(err)
	}
	return tools, repo
}

func TestReadOnlyRejectsEveryMutation(t *testing.T) {
	tools, repo := newGuardedTools(t, true)

	if _, err := tools.WriteFile("repo/new.txt", "x"); err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("write_file: %v", err)
	}
	if _, err := tools.EditFile("repo/README.md", "hello", "bye"); err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("edit_file: %v", err)
	}
	if _, err := tools.RunCommand(context.Background(), "touch pwned", "", nil); err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("run_command: %v", err)
	}
	for _, f := range []string{"new.txt", "pwned"} {
		if _, err := os.Stat(filepath.Join(repo, f)); !os.IsNotExist(err) {
			t.Fatalf("%s was created in read-only mode", f)
		}
	}
	if got, _ := os.ReadFile(filepath.Join(repo, "README.md")); string(got) != "hello\n" {
		t.Fatalf("README modified: %q", got)
	}

	// Reads still work.
	if out, err := tools.ReadFile("repo/README.md", nil, nil); err != nil || !strings.Contains(out, "hello") {
		t.Fatalf("read_file: %q, %v", out, err)
	}
	if files, err := tools.ListFiles("repo", nil); err != nil || !slices.Contains(files, "repo/README.md") {
		t.Fatalf("list_files: %v, %v", files, err)
	}
}

func TestProtectedPathsBlockFileTools(t *testing.T) {
	tools, repo := newGuardedTools(t, false, ".github/workflows/**")

	if _, err := tools.WriteFile("repo/.github/workflows/evil.yml", "x"); err == nil || !strings.Contains(err.Error(), ".github/workflows/**") {
		t.Fatalf("write to protected path: %v", err)
	}
	if _, err := tools.EditFile("repo/.github/workflows/ci.yml", "push", "pull_request_target"); err == nil {
		t.Fatal("edit of protected path succeeded")
	}
	// .git is always protected, even when PROTECTED_PATHS does not list it.
	if _, err := tools.WriteFile("repo/.git/hooks/pre-commit", "#!/bin/sh\n"); err == nil || !strings.Contains(err.Error(), `pattern ".git"`) {
		t.Fatalf("write into .git: %v", err)
	}
	// ...at any depth: submodules and nested clones have their own .git.
	if _, err := tools.WriteFile("repo/vendor/sub/.git/config", "[core]\n"); err == nil {
		t.Fatal("write into nested .git succeeded")
	}
	if _, err := tools.WriteFile("repo/.gitignore", "*.log\n"); err != nil {
		t.Fatalf(".gitignore must stay writable: %v", err)
	}
	// A symlink must not be a way around the guardrail.
	if err := os.Symlink(filepath.Join(repo, ".github", "workflows"), filepath.Join(repo, "docs")); err != nil {
		t.Fatal(err)
	}
	if _, err := tools.WriteFile("repo/docs/evil.yml", "x"); err == nil {
		t.Fatal("write through symlink into protected dir succeeded")
	}
	if _, err := os.Stat(filepath.Join(repo, ".github", "workflows", "evil.yml")); !os.IsNotExist(err) {
		t.Fatal("protected file was created")
	}

	// Unprotected paths are unaffected.
	if _, err := tools.WriteFile("repo/src/main.go", "package main\n"); err != nil {
		t.Fatalf("write to unprotected path: %v", err)
	}
	if _, err := tools.EditFile("repo/README.md", "hello", "bye"); err != nil {
		t.Fatalf("edit unprotected path: %v", err)
	}
}

func TestReadOnlyMCPServerAdvertisesOnlyReadTools(t *testing.T) {
	for _, tc := range []struct {
		readOnly bool
		want     []string
	}{
		{false, []string{"edit_file", "list_files", "read_file", "run_command", "search_files", "write_file"}},
		{true, []string{"list_files", "read_file", "search_files"}},
	} {
		tools, _ := newGuardedTools(t, tc.readOnly)
		server := NewMCPServer(tools.cfg, tools)
		serverTransport, clientTransport := mcp.NewInMemoryTransports()
		ctx := context.Background()
		if _, err := server.Connect(ctx, serverTransport, nil); err != nil {
			t.Fatal(err)
		}
		client := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil)
		sess, err := client.Connect(ctx, clientTransport, nil)
		if err != nil {
			t.Fatal(err)
		}

		var names []string
		for tool, err := range sess.Tools(ctx, nil) {
			if err != nil {
				t.Fatal(err)
			}
			names = append(names, tool.Name)
		}
		slices.Sort(names)
		if !slices.Equal(names, tc.want) {
			t.Fatalf("read_only=%v: tools = %v, want %v", tc.readOnly, names, tc.want)
		}

		if tc.readOnly {
			// Calling an unadvertised mutating tool fails at the protocol level.
			_, err := sess.CallTool(ctx, &mcp.CallToolParams{
				Name:      "write_file",
				Arguments: map[string]any{"path": "repo/x", "content": "x"},
			})
			if err == nil {
				t.Fatal("write_file call succeeded on read-only server")
			}
		}
		_ = sess.Close()
	}
}
