package hands

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// PreparePath is where the Brain's runner asks Hands to prepare the
// workspace. It is plain HTTP, not an MCP tool, so it is never among the
// tools an agent is offered.
const PreparePath = "/prepare"

// PrepareRequest names what a session works on. An empty repository means
// the session has no workspace; the call still seals the endpoint.
type PrepareRequest struct {
	Repository string `json:"repository,omitempty"`
	Ref        string `json:"ref,omitempty"`
	Branch     string `json:"branch,omitempty"`
}

// Preparer clones a session's repository into the workspace, once.
type Preparer struct {
	Config Config
	// TokenURL is the orchestrator's repository-token endpoint; TokenFile
	// holds this pod's service account token for it.
	TokenURL, TokenFile string
	// Insecure also allows git:// and http:// repositories, for tests
	// against a git server inside the cluster. No token is sent to them.
	Insecure bool
	// Home is where git's configuration and credential store are written.
	Home   string
	Run    CommandRunner
	Client *http.Client
	Setenv func(key, value string) error
	// TokenPatience is how long the token is asked for while the
	// orchestrator cannot give it yet; 0 means two minutes.
	TokenPatience time.Duration

	mu   sync.Mutex
	done *PrepareRequest
}

// errConflict is a second request that differs from the first.
var errConflict = errors.New("the workspace was already prepared for something else")

// ServeHTTP implements http.Handler.
func (p *Preparer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req PrepareRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, "the body is not a prepare request", http.StatusBadRequest)
		return
	}
	err := p.Prepare(r.Context(), req)
	switch {
	case errors.Is(err, errConflict):
		http.Error(w, err.Error(), http.StatusConflict)
	case err != nil:
		slog.Error("prepare the workspace", "error", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

// Prepare does the work of the first request. Repeating that request is
// answered without doing anything, so a restarted runner can ask again;
// anything else is refused. A failed attempt leaves the endpoint sealed:
// the sandbox is not reused.
func (p *Preparer) Prepare(ctx context.Context, req PrepareRequest) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done != nil {
		if *p.done == req {
			return nil
		}
		return errConflict
	}
	p.done = &req
	if req.Repository == "" {
		return nil
	}
	if err := p.prepare(ctx, req); err != nil {
		p.done = &PrepareRequest{Repository: "\x00failed"} // matches no request
		return err
	}
	slog.Info("workspace prepared", "ref", req.Ref, "branch", req.Branch)
	return nil
}

func (p *Preparer) prepare(ctx context.Context, req PrepareRequest) error {
	repo, err := url.Parse(req.Repository)
	plain := err == nil && p.Insecure && (repo.Scheme == "git" || repo.Scheme == "http")
	if err != nil || (repo.Scheme != "https" && !plain) || repo.Host == "" || repo.User != nil {
		return errors.New("the repository must be an https URL without credentials")
	}
	for what, v := range map[string]string{"ref": req.Ref, "branch": req.Branch} {
		// What git check-ref-format refuses and a revision could abuse.
		if strings.HasPrefix(v, "-") || strings.ContainsAny(v, " \t\r\n\\~^:?*[") || strings.Contains(v, "..") || strings.Contains(v, "@{") {
			return fmt.Errorf("the %s is not usable", what)
		}
	}
	token, err := p.token(ctx)
	if err != nil {
		return fmt.Errorf("fetch the repository token: %w", err)
	}
	run := p.Run
	if run == nil {
		run = DefaultCommandRunner
	}
	if token != "" && !plain {
		// The token goes to git's credential store in Hands' home, for the
		// repository's host alone, and never onto a command line.
		line := "https://x-access-token:" + url.QueryEscape(token) + "@" + repo.Host + "\n"
		store := filepath.Join(p.Home, ".git-credentials")
		if err := os.WriteFile(store, []byte(line), 0o600); err != nil {
			return err
		}
		if err := run(ctx, "git", "config", "--global", "credential.helper", "store"); err != nil {
			return err
		}
		if p.Config.ReadOnly {
			// Read-only Hands runs no command and never pushes: the token
			// is for the fetch below and is not kept after it.
			defer os.Remove(store)
		} else if repo.Host == "github.com" && p.Setenv != nil {
			_ = p.Setenv("GH_TOKEN", token) // for gh in run_command
		}
	}
	dir := p.Config.RepoDir
	if err := os.MkdirAll(dir, 0o775); err != nil {
		return err
	}
	// A workspace on a volume outlives the pod: a session that hibernated
	// comes back to the checkout it left, uncommitted changes included.
	// Only the credentials above, which were in the old pod's home, had
	// to be set up again.
	marker := filepath.Join(dir, ".git", preparedMarker)
	if was, err := os.ReadFile(marker); err == nil {
		if string(was) != req.Repository {
			return errors.New("the workspace holds another repository")
		}
		slog.Info("workspace kept from before", "branch", req.Branch)
		return nil
	}
	if entries, err := os.ReadDir(dir); err == nil && len(entries) > 0 && !onlyLostAndFound(entries) {
		return errors.New("the workspace is not empty and was not prepared for this session")
	}
	ref := req.Ref
	if ref == "" {
		ref = "HEAD"
	}
	steps := [][]string{
		// The Brain reads the workspace as another user of the same group.
		{"-C", dir, "init", "--quiet", "--shared=group"},
		{"-C", dir, "remote", "add", "origin", req.Repository},
		{"-C", dir, "fetch", "--quiet", "origin", ref},
	}
	if req.Branch != "" {
		steps = append(steps, []string{"-C", dir, "checkout", "--quiet", "-b", req.Branch, "FETCH_HEAD"})
	} else {
		steps = append(steps, []string{"-C", dir, "checkout", "--quiet", "--detach", "FETCH_HEAD"})
	}
	for _, args := range steps {
		if err := run(ctx, "git", args...); err != nil {
			return err
		}
	}
	// Best effort: where git was not really run there is nothing to mark.
	_ = os.WriteFile(marker, []byte(req.Repository), 0o644)
	if _, err := os.Lstat(filepath.Join(dir, "lost+found")); err == nil {
		// The volume's, not the repository's.
		if f, err := os.OpenFile(filepath.Join(dir, ".git", "info", "exclude"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644); err == nil {
			_, _ = f.WriteString("/lost+found\n")
			_ = f.Close()
		}
	}
	return nil
}

// preparedMarker, in the checkout's .git, names the repository a workspace
// was prepared from.
const preparedMarker = "tars-prepared"

// onlyLostAndFound reports whether a directory holds nothing but what a
// freshly made filesystem does.
func onlyLostAndFound(entries []os.DirEntry) bool {
	return len(entries) == 1 && entries[0].Name() == "lost+found"
}

// token asks the orchestrator for the session's repository token,
// authenticating as this pod. No endpoint means no token: a public
// repository, or a development setup.
func (p *Preparer) token(ctx context.Context) (string, error) {
	if p.TokenURL == "" {
		return "", nil
	}
	identity, err := os.ReadFile(p.TokenFile)
	if err != nil {
		return "", err
	}
	client := p.Client
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	// The orchestrator may not answer yet, and says 503 while the pod this
	// one replaces is still terminating: the token is one pod's at a time.
	// Both pass; any other refusal is final.
	patience := p.TokenPatience
	if patience <= 0 {
		patience = 2 * time.Minute
	}
	deadline := time.Now().Add(patience)
	var last error
	wait := time.Duration(0)
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if time.Now().Add(wait).After(deadline) {
				return "", last
			}
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(wait):
			}
		}
		wait = time.Duration(min(attempt+1, 5)) * time.Second
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.TokenURL, bytes.NewReader(nil))
		if err != nil {
			return "", err
		}
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(identity)))
		res, err := client.Do(req)
		if err != nil {
			last = err
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
		res.Body.Close()
		if res.StatusCode >= 500 {
			last = fmt.Errorf("status %d: %s", res.StatusCode, strings.TrimSpace(string(body)))
			if after, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil && after >= 0 {
				wait = time.Duration(min(after, 10)) * time.Second
			}
			continue
		}
		if res.StatusCode != http.StatusOK {
			return "", fmt.Errorf("status %d: %s", res.StatusCode, strings.TrimSpace(string(body)))
		}
		var out struct {
			Token string `json:"token"`
		}
		if err := json.Unmarshal(body, &out); err != nil {
			return "", err
		}
		return out.Token, nil
	}
}
