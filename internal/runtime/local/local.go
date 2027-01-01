// Package local is a runtime whose agents are processes on this machine: a
// tars-brain-runner relay and, under it, a harness. It exercises the whole
// path from attach listener to harness without a cluster, and gives no
// isolation whatever.
package local

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/acplink"
	"github.com/b0bby31/tars/internal/attach"
	"github.com/b0bby31/tars/internal/resulttool"
	"github.com/b0bby31/tars/internal/store"
)

// Runtime starts one relay process per session.
type Runtime struct {
	// Runner is the command that runs the relay, such as
	// ["tars-brain-runner", "relay"]. The harness command follows "--".
	Runner []string
	// Harness is the ACP harness command.
	Harness []string
	// ResultTool is the command of the result tool, such as
	// ["tars-brain-runner", "result-tool"]. Without it, profiles with an
	// outputSchema cannot hand a result in.
	ResultTool []string
	// AttachURL is where relays reach this orchestrator's attach listener.
	AttachURL string
	// Root holds one workspace directory per session; it is created.
	Root string
	// MCPServers are given to every session.
	MCPServers []acp.MCPServer
	// Env is added to the relay's environment, which is this process's.
	Env []string
	// Version is reported to harnesses.
	Version string
	// Failed is told when a relay exits; it is engine.Engine.StartupFailed.
	Failed func(sessionID string, err error)
	// Stderr receives the relays' and harnesses' diagnostics.
	Stderr io.Writer
	Logger *slog.Logger

	mu     sync.Mutex
	agents map[string]*agent // by session
	tokens map[string]string // credential hash to session
}

type agent struct {
	cmd *exec.Cmd
	dir string
	// tmp holds the result socket, on a path short enough for one.
	tmp    string
	schema json.RawMessage // the profile's outputSchema, if any
	model  string
	token  string // hash
	done   chan struct{}
	// kept is set when the agent is stopped for a suspension: its
	// workspace stays for the agent that comes next.
	kept bool
}

var _ attach.Backend = (*Runtime)(nil)

func hash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// safeName makes a session id usable as a directory name.
// EnvHarnessState names, to a harness, a directory of its own that lasts as
// long as its session's workspace does: where it keeps what it must find
// again after a suspension.
const EnvHarnessState = "TARS_HARNESS_STATE_DIR"

// stateOf is the harness's directory for the session whose workspace is dir.
func stateOf(dir string) string { return dir + ".state" }

// scrub removes a session's workspace and what its harness kept.
func scrub(dir string) {
	_ = os.RemoveAll(dir)
	_ = os.RemoveAll(stateOf(dir))
}

func safeName(id string) string {
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:8])
}

// Provision implements engine.Runtime.
func (r *Runtime) Provision(ctx context.Context, s *store.Session) error {
	if len(r.Runner) == 0 || len(r.Harness) == 0 {
		return errors.New("no runner or harness command is configured")
	}
	// An agent still there is replaced; its workspace, or the one a
	// suspension kept, is the new agent's.
	_ = r.Suspend(ctx, s.ID)
	dir := filepath.Join(r.Root, safeName(s.ID))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// Symlinks resolved, so the harness and the orchestrator agree on cwd.
	if real, err := filepath.EvalSymlinks(dir); err == nil {
		dir = real
	}
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		return err
	}
	token := hex.EncodeToString(secret[:])

	var profile struct {
		OutputSchema json.RawMessage `json:"outputSchema"`
	}
	_ = json.Unmarshal(s.ProfileSnapshot, &profile)
	tmp, err := os.MkdirTemp("", "tars-")
	if err != nil {
		return err
	}
	socket := filepath.Join(tmp, "result.sock")

	args := append(append(append([]string{}, r.Runner[1:]...), "--"), r.Harness...)
	cmd := exec.Command(r.Runner[0], args...)
	cmd.Dir = dir
	cmd.Env = append(append(os.Environ(), r.Env...),
		"TARS_ATTACH_URL="+r.AttachURL, "TARS_ATTACH_TOKEN="+token, "TARS_WORKSPACE_DIR="+dir,
		EnvHarnessState+"="+stateOf(dir),
		resulttool.EnvSocket+"="+socket)
	cmd.Stderr = r.Stderr
	if cmd.Stderr == nil {
		cmd.Stderr = os.Stderr
	}
	// A process group of its own, so that a relay that will not stop can be
	// killed with whatever it started beside its harness. The harness and
	// its children are a group the relay ends itself.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	a := &agent{cmd: cmd, dir: dir, tmp: tmp, model: s.Model, token: hash(token), done: make(chan struct{})}
	if len(profile.OutputSchema) > 0 && string(profile.OutputSchema) != "null" {
		a.schema = profile.OutputSchema
	}
	// Registered and started under one lock: the credential must be known
	// before the relay dials, and Release must see a started process.
	r.mu.Lock()
	if r.agents == nil {
		r.agents, r.tokens = map[string]*agent{}, map[string]string{}
	}
	if err := cmd.Start(); err != nil {
		r.mu.Unlock()
		scrub(dir)
		_ = os.RemoveAll(tmp)
		return fmt.Errorf("start the relay: %w", err)
	}
	r.agents[s.ID], r.tokens[a.token] = a, s.ID
	r.mu.Unlock()
	go func() {
		err := cmd.Wait()
		close(a.done)
		// A relay that exits while its session still wants it has failed.
		// Once attached the engine learns that from the link; before, from here.
		if r.forget(s.ID, a) && r.Failed != nil {
			r.Failed(s.ID, fmt.Errorf("the relay exited: %v", describe(err)))
		}
	}()
	return nil
}

func describe(err error) string {
	if err == nil {
		return "exit status 0"
	}
	return err.Error()
}

// forget drops an agent's records and workspace. It reports whether the
// agent was still the session's.
func (r *Runtime) forget(sessionID string, a *agent) bool {
	r.mu.Lock()
	current := r.agents[sessionID] == a
	if current {
		delete(r.agents, sessionID)
	}
	delete(r.tokens, a.token)
	kept := a.kept
	r.mu.Unlock()
	if current {
		if !kept {
			scrub(a.dir)
		}
		_ = os.RemoveAll(a.tmp)
	}
	return current
}

// Suspend implements engine.Suspender: the relay and its harness stop, the
// session's directory stays.
func (r *Runtime) Suspend(_ context.Context, sessionID string) error {
	return r.stop(sessionID, true)
}

// Release implements engine.Runtime.
func (r *Runtime) Release(_ context.Context, sessionID string) error {
	return r.stop(sessionID, false)
}

func (r *Runtime) stop(sessionID string, keep bool) error {
	r.mu.Lock()
	a := r.agents[sessionID]
	if a != nil {
		a.kept = keep
	}
	r.mu.Unlock()
	if a == nil {
		if !keep && r.Root != "" {
			// What a suspension left behind.
			dir := filepath.Join(r.Root, safeName(sessionID))
			if real, err := filepath.EvalSymlinks(dir); err == nil {
				dir = real
			}
			scrub(dir)
		}
		return nil
	}
	r.forget(sessionID, a)
	// The relay stops its harness, and what that started, when it is
	// interrupted.
	_ = a.cmd.Process.Signal(os.Interrupt)
	select {
	case <-a.done:
	case <-time.After(5 * time.Second):
		_ = syscall.Kill(-a.cmd.Process.Pid, syscall.SIGKILL)
		<-a.done
	}
	return nil
}

// Close releases every session.
func (r *Runtime) Close() {
	r.mu.Lock()
	ids := make([]string, 0, len(r.agents))
	for id := range r.agents {
		ids = append(ids, id)
	}
	r.mu.Unlock()
	for _, id := range ids {
		_ = r.Release(context.Background(), id)
	}
}

// Authenticate implements attach.Backend. A local relay's credential names
// its session, so that is its identity.
func (r *Runtime) Authenticate(req *http.Request) (attach.Identity, error) {
	token, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	if !ok || token == "" {
		return "", errors.New("no credential")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	// The lookup is by hash, so its timing says nothing about the token.
	id, ok := r.tokens[hash(token)]
	if !ok {
		return "", errors.New("unknown credential")
	}
	return attach.Identity(id), nil
}

// Session implements attach.Backend.
func (r *Runtime) Session(_ context.Context, who attach.Identity) (string, error) {
	return string(who), nil
}

// Setup implements attach.Backend.
func (r *Runtime) Setup(_ context.Context, sessionID string) (attach.Setup, error) {
	r.mu.Lock()
	a := r.agents[sessionID]
	r.mu.Unlock()
	if a == nil {
		return attach.Setup{}, errors.New("the session has no relay")
	}
	servers := append([]acp.MCPServer(nil), r.MCPServers...)
	if a.schema != nil && len(r.ResultTool) > 0 {
		servers = append(servers, acp.MCPServer{
			Name: resulttool.ServerName, Command: r.ResultTool[0], Args: r.ResultTool[1:],
			Env: []acp.NameValue{
				{Name: resulttool.EnvSchema, Value: string(a.schema)},
				{Name: resulttool.EnvSocket, Value: filepath.Join(a.tmp, "result.sock")},
			},
		})
	}
	return attach.Setup{ACP: acplink.Setup{Cwd: a.dir, MCPServers: servers, ClientVersion: r.Version, Model: a.model}}, nil
}
