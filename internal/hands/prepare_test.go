package hands

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPrepare(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	ctx := context.Background()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")

	identity := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(identity, []byte("pod-identity\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	asked := 0
	orchestrator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked++
		if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer pod-identity" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"token":"s3cret/+"}`))
	}))
	defer orchestrator.Close()

	var commands [][]string
	p := &Preparer{
		Config: Config{RepoDir: filepath.Join(t.TempDir(), "workspace")}, Home: home,
		TokenURL: orchestrator.URL, TokenFile: identity,
		Setenv: func(k, v string) error { t.Setenv(k, v); return nil },
		Run: func(_ context.Context, name string, args ...string) error {
			commands = append(commands, append([]string{name}, args...))
			return nil
		},
	}
	// Nothing unusable reaches git, and a refused request does not seal.
	for _, bad := range []PrepareRequest{
		{Repository: "git@github.com:acme/app.git"},
		{Repository: "https://user:pw@github.com/acme/app.git"},
		{Repository: "file:///etc"},
		{Repository: "https://github.com/acme/app.git", Ref: "--upload-pack=evil"},
		{Repository: "https://github.com/acme/app.git", Branch: "a b"},
		{Repository: "https://github.com/acme/app.git", Ref: "main\r"},
		{Repository: "https://github.com/acme/app.git", Ref: "main..other"},
		{Repository: "https://github.com/acme/app.git", Ref: "main@{1}"},
		{Repository: "https://github.com/acme/app.git", Branch: "a/../b"},
	} {
		q := &Preparer{Config: p.Config, Home: home, Run: p.Run}
		if err := q.Prepare(ctx, bad); err == nil {
			t.Errorf("%+v was accepted", bad)
		}
	}
	if len(commands) != 0 {
		t.Fatalf("git ran for a refused request: %v", commands)
	}

	req := PrepareRequest{Repository: "https://github.com/acme/app.git", Ref: "main", Branch: "tars/s1-abcd"}
	if err := p.Prepare(ctx, req); err != nil {
		t.Fatal(err)
	}
	dir := p.Config.RepoDir
	want := [][]string{
		{"git", "config", "--global", "credential.helper", "store"},
		{"git", "-C", dir, "init", "--quiet", "--shared=group"},
		{"git", "-C", dir, "remote", "add", "origin", "https://github.com/acme/app.git"},
		{"git", "-C", dir, "fetch", "--quiet", "origin", "main"},
		{"git", "-C", dir, "checkout", "--quiet", "-b", "tars/s1-abcd", "FETCH_HEAD"},
	}
	if len(commands) != len(want) {
		t.Fatalf("commands: %v", commands)
	}
	for i := range want {
		if strings.Join(commands[i], " ") != strings.Join(want[i], " ") {
			t.Errorf("command %d: %v, want %v", i, commands[i], want[i])
		}
		if strings.Contains(strings.Join(commands[i], " "), "s3cret") {
			t.Errorf("the token is on a command line: %v", commands[i])
		}
	}
	creds, err := os.ReadFile(filepath.Join(home, ".git-credentials"))
	if err != nil || string(creds) != "https://x-access-token:s3cret%2F%2B@github.com\n" {
		t.Fatalf("credential store: %q %v", creds, err)
	}
	if info, _ := os.Stat(filepath.Join(home, ".git-credentials")); info.Mode().Perm() != 0o600 {
		t.Fatalf("credential store mode %v", info.Mode())
	}
	if os.Getenv("GH_TOKEN") != "s3cret/+" {
		t.Fatal("GH_TOKEN is not set for gh")
	}

	// The same request again is a no-op; another is refused. Neither
	// fetches the token again.
	if err := p.Prepare(ctx, req); err != nil {
		t.Fatalf("repeating the request: %v", err)
	}
	other := req
	other.Repository = "https://github.com/acme/other.git"
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, PreparePath, strings.NewReader(`{"repository":"https://github.com/acme/other.git"}`)))
	if rec.Code != http.StatusConflict {
		t.Fatalf("a different request: %d", rec.Code)
	}
	if asked != 1 || len(commands) != len(want) {
		t.Fatalf("token asked %d times, %d commands", asked, len(commands))
	}
}

func TestPrepareWithoutWorkspaceSeals(t *testing.T) {
	ctx := context.Background()
	ran := false
	p := &Preparer{Config: Config{RepoDir: t.TempDir()}, Home: t.TempDir(), TokenURL: "http://127.0.0.1:1",
		Run: func(context.Context, string, ...string) error { ran = true; return nil }}
	if err := p.Prepare(ctx, PrepareRequest{}); err != nil {
		t.Fatal(err)
	}
	if err := p.Prepare(ctx, PrepareRequest{Repository: "https://github.com/acme/app.git"}); err == nil || ran {
		t.Fatal("a sealed sandbox was prepared afterwards")
	}
}

func TestPrepareClonesForReal(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	ctx := context.Background()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	// The steps are run against a local repository, past the https check.
	origin := t.TempDir()
	git := func(dir string, args ...string) {
		t.Helper()
		if err := DefaultCommandRunner(ctx, "git", append([]string{"-C", dir, "-c", "user.name=t", "-c", "user.email=t@example.com"}, args...)...); err != nil {
			t.Fatal(err)
		}
	}
	git(origin, "init", "--quiet", "-b", "main")
	if err := os.WriteFile(filepath.Join(origin, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	git(origin, "add", ".")
	git(origin, "commit", "--quiet", "-m", "first")

	dir := filepath.Join(t.TempDir(), "workspace")
	p := &Preparer{Config: Config{RepoDir: dir}, Home: os.Getenv("HOME"),
		Run: func(ctx context.Context, name string, args ...string) error {
			for i, a := range args {
				if a == "https://example.com/acme/app.git" {
					args[i] = origin
				}
			}
			return DefaultCommandRunner(ctx, name, args...)
		}}
	if err := p.Prepare(ctx, PrepareRequest{Repository: "https://example.com/acme/app.git", Ref: "main", Branch: "tars/x-1"}); err != nil {
		t.Fatal(err)
	}
	if raw, err := os.ReadFile(filepath.Join(dir, "README.md")); err != nil || string(raw) != "hello\n" {
		t.Fatalf("the workspace has no checkout: %q %v", raw, err)
	}
	head, _ := os.ReadFile(filepath.Join(dir, ".git", "HEAD"))
	if strings.TrimSpace(string(head)) != "ref: refs/heads/tars/x-1" {
		t.Fatalf("HEAD = %q", head)
	}

	// The session hibernates and wakes: a new Hands finds the workspace as
	// it was left, uncommitted work included, and fetches nothing.
	if err := os.WriteFile(filepath.Join(dir, "wip.txt"), []byte("half done\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var ran [][]string
	woken := &Preparer{Config: Config{RepoDir: dir}, Home: os.Getenv("HOME"),
		Run: func(_ context.Context, name string, args ...string) error {
			ran = append(ran, append([]string{name}, args...))
			return nil
		}}
	if err := woken.Prepare(ctx, PrepareRequest{Repository: "https://example.com/acme/app.git", Ref: "main", Branch: "tars/x-1"}); err != nil {
		t.Fatal(err)
	}
	if len(ran) != 0 {
		t.Fatalf("a kept workspace was prepared again: %v", ran)
	}
	if raw, _ := os.ReadFile(filepath.Join(dir, "wip.txt")); string(raw) != "half done\n" {
		t.Fatalf("uncommitted work after waking: %q", raw)
	}
	head, _ = os.ReadFile(filepath.Join(dir, ".git", "HEAD"))
	if strings.TrimSpace(string(head)) != "ref: refs/heads/tars/x-1" {
		t.Fatalf("HEAD after waking = %q", head)
	}
	// A workspace is never another session's.
	other := &Preparer{Config: Config{RepoDir: dir}, Home: os.Getenv("HOME"), Run: woken.Run}
	if err := other.Prepare(ctx, PrepareRequest{Repository: "https://example.com/acme/other.git"}); err == nil || len(ran) != 0 {
		t.Fatalf("a workspace of another repository was taken over: %v %v", err, ran)
	}
	stray := filepath.Join(t.TempDir(), "stray")
	if err := os.MkdirAll(stray, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stray, "leftover"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	dirty := &Preparer{Config: Config{RepoDir: stray}, Home: os.Getenv("HOME"), Run: woken.Run}
	if err := dirty.Prepare(ctx, PrepareRequest{Repository: "https://example.com/acme/app.git"}); err == nil || len(ran) != 0 {
		t.Fatalf("a workspace with something else in it was used: %v %v", err, ran)
	}
}

func TestPrepareInsecureRepositories(t *testing.T) {
	ctx := context.Background()
	identity := filepath.Join(t.TempDir(), "token")
	_ = os.WriteFile(identity, []byte("pod"), 0o600)
	orchestrator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"token":"s3cret"}`))
	}))
	defer orchestrator.Close()
	home := t.TempDir()
	run := func(context.Context, string, ...string) error { return nil }
	req := PrepareRequest{Repository: "git://git.test.svc:9418/fixture.git", Ref: "main", Branch: "tars/x"}
	if err := (&Preparer{Config: Config{RepoDir: t.TempDir()}, Home: home, Run: run}).Prepare(ctx, req); err == nil {
		t.Fatal("a git:// repository was accepted")
	}
	p := &Preparer{Config: Config{RepoDir: t.TempDir()}, Home: home, Run: run, Insecure: true, TokenURL: orchestrator.URL, TokenFile: identity}
	if err := p.Prepare(ctx, req); err != nil {
		t.Fatal(err)
	}
	// A token is never stored for a transport that would send it in clear.
	if _, err := os.Stat(filepath.Join(home, ".git-credentials")); err == nil {
		t.Fatal("a token was stored for a plain-text repository")
	}
}

// TestPrepareWaitsForTheToken: while the orchestrator says the pod before
// this one is still terminating, Hands asks again instead of sealing the
// sandbox; a refusal is final at once.
func TestPrepareWaitsForTheToken(t *testing.T) {
	ctx := context.Background()
	identity := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(identity, []byte("pod-identity"), 0o600); err != nil {
		t.Fatal(err)
	}
	asked, status := 0, http.StatusServiceUnavailable
	orchestrator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked++
		switch {
		case status != http.StatusServiceUnavailable:
			http.Error(w, "the token was already issued", status)
		case asked < 3:
			w.Header().Set("Retry-After", "0")
			http.Error(w, "the pod that has the token is still terminating", status)
		default:
			_, _ = w.Write([]byte(`{"token":""}`))
		}
	}))
	defer orchestrator.Close()
	prepare := func() error {
		p := &Preparer{
			Config: Config{RepoDir: filepath.Join(t.TempDir(), "workspace")}, Home: t.TempDir(),
			TokenURL: orchestrator.URL, TokenFile: identity, TokenPatience: 5 * time.Second,
			Run: func(context.Context, string, ...string) error { return nil },
		}
		return p.Prepare(ctx, PrepareRequest{Repository: "https://github.com/acme/app.git"})
	}
	if err := prepare(); err != nil || asked != 3 {
		t.Fatalf("asked %d times: %v", asked, err)
	}
	asked, status = 0, http.StatusForbidden
	if err := prepare(); err == nil || asked != 1 {
		t.Fatalf("a refusal: asked %d times: %v", asked, err)
	}
	// And not for ever.
	asked, status = 0, http.StatusServiceUnavailable
	p := &Preparer{Config: Config{RepoDir: t.TempDir()}, Home: t.TempDir(), TokenURL: "http://127.0.0.1:1", TokenFile: identity, TokenPatience: 50 * time.Millisecond}
	if err := p.Prepare(ctx, PrepareRequest{Repository: "https://github.com/acme/app.git"}); err == nil {
		t.Fatal("no orchestrator, and a token")
	}
}

// TestPrepareReadOnlyKeepsNoToken: read-only Hands has the token for the
// fetch and not after it.
func TestPrepareReadOnlyKeepsNoToken(t *testing.T) {
	home := t.TempDir()
	identity := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(identity, []byte("pod-identity"), 0o600); err != nil {
		t.Fatal(err)
	}
	orchestrator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"token":"s3cret"}`))
	}))
	defer orchestrator.Close()
	sawAtFetch, env := false, map[string]string{}
	p := &Preparer{
		Config: Config{RepoDir: filepath.Join(t.TempDir(), "workspace"), ReadOnly: true}, Home: home,
		TokenURL: orchestrator.URL, TokenFile: identity,
		Setenv: func(k, v string) error { env[k] = v; return nil },
		Run: func(_ context.Context, _ string, args ...string) error {
			if len(args) > 2 && args[2] == "fetch" {
				raw, _ := os.ReadFile(filepath.Join(home, ".git-credentials"))
				sawAtFetch = strings.Contains(string(raw), "s3cret")
			}
			return nil
		},
	}
	if err := p.Prepare(context.Background(), PrepareRequest{Repository: "https://github.com/acme/app.git"}); err != nil {
		t.Fatal(err)
	}
	if !sawAtFetch {
		t.Error("the fetch had no credential")
	}
	if _, err := os.Stat(filepath.Join(home, ".git-credentials")); err == nil || len(env) != 0 {
		t.Errorf("after the fetch the credential store is still there, or the environment has %v", env)
	}
}
