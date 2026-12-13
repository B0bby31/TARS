package hands

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func makeTestTools(t *testing.T, opts ...func(*Config)) *Tools {
	t.Helper()
	ws := filepath.Join(t.TempDir(), "workspace")
	repo := filepath.Join(ws, "repo")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		WorkspaceRoot:         ws,
		RepoDir:               repo,
		CommandTimeoutSeconds: 5,
		MaxOutputBytes:        4096,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	tools, err := NewTools(cfg)
	if err != nil {
		t.Fatalf("NewTools failed: %v", err)
	}
	return tools
}

func TestResolveWorkspacePathRejectsTraversalAndEscapingSymlinks(t *testing.T) {
	base := t.TempDir()
	ws := filepath.Join(base, "workspace")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(base, "secret.txt")
	if err := os.WriteFile(outside, []byte("top-secret"), 0o644); err != nil {
		t.Fatal(err)
	}

	var wsErr *WorkspaceError
	for _, bad := range []string{"../secret.txt", "/etc/passwd"} {
		_, err := ResolveWorkspacePath(ws, bad)
		if !errors.As(err, &wsErr) {
			t.Fatalf("expected WorkspaceError for %q, got %v", bad, err)
		}
	}

	link := filepath.Join(ws, "escape-link")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	if _, err := ResolveWorkspacePath(ws, "escape-link"); !errors.As(err, &wsErr) {
		t.Fatalf("expected WorkspaceError for escaping symlink, got %v", err)
	}
}

func TestWriteReadAndEditFile(t *testing.T) {
	tools := makeTestTools(t)

	writeMsg, err := tools.WriteFile("repo/app.yaml", "kind: Deployment\nreplicas: 1\nreplicas: 1\n")
	if err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if !strings.Contains(writeMsg, "repo/app.yaml") {
		t.Fatalf("unexpected write message: %q", writeMsg)
	}

	readFull, err := tools.ReadFile("repo/app.yaml", nil, nil)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	if !strings.Contains(readFull, "1: kind: Deployment") || !strings.Contains(readFull, "2: replicas: 1") {
		t.Fatalf("unexpected read output:\n%s", readFull)
	}

	s, e := 2, 2
	readSlice, err := tools.ReadFile("repo/app.yaml", &s, &e)
	if err != nil {
		t.Fatalf("ReadFile slice failed: %v", err)
	}
	if readSlice != "2: replicas: 1" {
		t.Fatalf("got %q, want %q", readSlice, "2: replicas: 1")
	}

	editMsg, err := tools.EditFile("repo/app.yaml", "replicas: 1", "replicas: 2")
	if err != nil {
		t.Fatalf("EditFile failed: %v", err)
	}
	if !strings.Contains(editMsg, "Replaced 2 occurrence(s)") {
		t.Fatalf("unexpected edit message: %q", editMsg)
	}

	afterEdit, err := tools.ReadFile("repo/app.yaml", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(afterEdit, "replicas: 2") {
		t.Fatalf("expected updated content, got:\n%s", afterEdit)
	}

	if _, err := tools.EditFile("repo/app.yaml", "not-present", "x"); err == nil {
		t.Fatal("expected error when target substring is missing")
	}
}

func TestListFilesSkipsGitAndRespectsMaxDepth(t *testing.T) {
	tools := makeTestTools(t)
	if err := os.MkdirAll(filepath.Join(tools.cfg.RepoDir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tools.cfg.RepoDir, ".git", "config"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"repo/a.yaml", "repo/sub/b.yaml", "repo/sub/deep/c.yaml"} {
		if _, err := tools.WriteFile(f, "v"); err != nil {
			t.Fatal(err)
		}
	}

	depth1 := 1
	shallow, err := tools.ListFiles("repo", &depth1)
	if err != nil {
		t.Fatalf("ListFiles depth 1 failed: %v", err)
	}
	if !reflect.DeepEqual(shallow, []string{"repo/a.yaml"}) {
		t.Fatalf("shallow = %v, want [repo/a.yaml]", shallow)
	}

	depth4 := 4
	all, err := tools.ListFiles("repo", &depth4)
	if err != nil {
		t.Fatalf("ListFiles depth 4 failed: %v", err)
	}
	wantAll := []string{"repo/a.yaml", "repo/sub/b.yaml", "repo/sub/deep/c.yaml"}
	if !reflect.DeepEqual(all, wantAll) {
		t.Fatalf("all = %v, want %v", all, wantAll)
	}
}

func TestSearchFilesFindsMatchesAndSkipsGit(t *testing.T) {
	tools := makeTestTools(t)
	if err := os.MkdirAll(filepath.Join(tools.cfg.RepoDir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tools.cfg.RepoDir, ".git", "HEAD"), []byte("needle-in-git"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := tools.WriteFile("repo/deploy.yaml", "image: nginx\nname: needle\n"); err != nil {
		t.Fatal(err)
	}

	out, err := tools.SearchFiles(context.Background(), "needle", "")
	if err != nil {
		t.Fatalf("SearchFiles failed: %v", err)
	}
	if !strings.Contains(out, "deploy.yaml") {
		t.Fatalf("expected deploy.yaml in output, got %q", out)
	}
	if strings.Contains(out, "needle-in-git") {
		t.Fatalf("expected .git to be skipped, got %q", out)
	}
}

func TestRunCommandCaptureTimeoutAndTruncation(t *testing.T) {
	tools := makeTestTools(t, func(c *Config) {
		c.MaxOutputBytes = 1024
		c.CommandTimeoutSeconds = 10
	})

	res, err := tools.RunCommand(context.Background(), "printf 'hello'; printf 'err' >&2", "", nil)
	if err != nil {
		t.Fatalf("RunCommand failed: %v", err)
	}
	if res.ExitCode != 0 || res.TimedOut || res.Stdout != "hello" || res.Stderr != "err" {
		t.Fatalf("unexpected RunCommand result: %+v", res)
	}

	big, err := tools.RunCommand(context.Background(), "head -c 2000 /dev/zero | tr '\\0' 'x'", "", nil)
	if err != nil {
		t.Fatalf("RunCommand big output failed: %v", err)
	}
	if big.ExitCode != 0 || !strings.HasSuffix(big.Stdout, "...[truncated]") || len(big.Stdout) > 1024 {
		t.Fatalf("unexpected truncated result: exit=%d len=%d stdout=%q", big.ExitCode, len(big.Stdout), big.Stdout)
	}

	to := 1
	timed, err := tools.RunCommand(context.Background(), "sleep 5", "", &to)
	if err != nil {
		t.Fatalf("RunCommand timeout failed: %v", err)
	}
	if !timed.TimedOut || timed.ExitCode != -1 {
		t.Fatalf("expected timed out result, got %+v", timed)
	}
}

func TestRunCommandPreservesPath(t *testing.T) {
	customBin := filepath.Join(t.TempDir(), "custom-bin")
	if err := os.MkdirAll(customBin, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", customBin+":"+os.Getenv("PATH"))

	tools := makeTestTools(t)
	res, err := tools.RunCommand(context.Background(), `printf "%s" "$PATH"`, "", nil)
	if err != nil {
		t.Fatalf("RunCommand failed: %v", err)
	}
	if res.ExitCode != 0 || res.TimedOut {
		t.Fatalf("unexpected result: %+v", res)
	}
	if !strings.Contains(res.Stdout, customBin) {
		t.Fatalf("expected %q in PATH %q", customBin, res.Stdout)
	}
}
