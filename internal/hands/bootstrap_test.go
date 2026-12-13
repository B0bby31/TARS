package hands

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
)

func TestBootstrapConfiguresGitGhAndClonesRepo(t *testing.T) {
	ws := filepath.Join(t.TempDir(), "workspace")
	repoDir := filepath.Join(ws, "repo")
	cfg := Config{
		WorkspaceRoot:  ws,
		RepoDir:        repoDir,
		RepoURL:        "https://github.com/example/cluster.git",
		RepoBranch:     "main",
		GitAuthorName:  "Bot",
		GitAuthorEmail: "bot@example.com",
	}

	var calls [][]string
	runner := func(_ context.Context, name string, args ...string) error {
		calls = append(calls, append([]string{name}, args...))
		return nil
	}

	getenv := func(k string) string {
		if k == "GH_TOKEN" {
			return "ghp_123"
		}
		return ""
	}

	if err := BootstrapWorkspace(context.Background(), cfg, getenv, runner); err != nil {
		t.Fatalf("BootstrapWorkspace failed: %v", err)
	}

	wantCalls := [][]string{
		{"git", "config", "--global", "user.name", "Bot"},
		{"git", "config", "--global", "user.email", "bot@example.com"},
		{"git", "config", "--global", "--add", "safe.directory", "*"},
		{"gh", "auth", "setup-git"},
		{"git", "clone", "--branch", "main", "https://github.com/example/cluster.git", repoDir},
	}

	for _, want := range wantCalls {
		if !containsCall(calls, want) {
			t.Fatalf("expected call %v in %v", want, calls)
		}
	}
}

func TestBootstrapSkipsGhAndExistingClone(t *testing.T) {
	ws := filepath.Join(t.TempDir(), "workspace")
	repoDir := filepath.Join(ws, "repo")
	if err := os.MkdirAll(filepath.Join(repoDir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := Config{
		WorkspaceRoot:  ws,
		RepoDir:        repoDir,
		RepoURL:        "https://github.com/example/cluster.git",
		GitAuthorName:  "Bot",
		GitAuthorEmail: "bot@example.com",
	}

	var calls [][]string
	runner := func(_ context.Context, name string, args ...string) error {
		calls = append(calls, append([]string{name}, args...))
		return nil
	}

	if err := BootstrapWorkspace(context.Background(), cfg, func(string) string { return "" }, runner); err != nil {
		t.Fatalf("BootstrapWorkspace failed: %v", err)
	}

	for _, c := range calls {
		if len(c) >= 2 && c[0] == "gh" && c[1] == "auth" {
			t.Fatalf("did not expect gh auth call, got %v", calls)
		}
		if len(c) >= 2 && c[0] == "git" && c[1] == "clone" {
			t.Fatalf("did not expect git clone call, got %v", calls)
		}
	}
}

func containsCall(calls [][]string, want []string) bool {
	return slices.ContainsFunc(calls, func(got []string) bool {
		return reflect.DeepEqual(got, want)
	})
}
