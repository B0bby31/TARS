// Package app wires the session API together: store, engine, runtime and
// HTTP handler.
package app

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/acplink"
	"github.com/b0bby31/tars/internal/artifacts"
	"github.com/b0bby31/tars/internal/attach"
	"github.com/b0bby31/tars/internal/blob"
	"github.com/b0bby31/tars/internal/controlmcp"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/harness"
	"github.com/b0bby31/tars/internal/harnesscreds"
	"github.com/b0bby31/tars/internal/harnesses"
	"github.com/b0bby31/tars/internal/httpapi"
	"github.com/b0bby31/tars/internal/relay"
	"github.com/b0bby31/tars/internal/runtime/inprocess"
	"github.com/b0bby31/tars/internal/runtime/kube"
	"github.com/b0bby31/tars/internal/runtime/local"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/memory"
	"github.com/b0bby31/tars/internal/stream"
	"github.com/b0bby31/tars/internal/streamproxy"
	"github.com/b0bby31/tars/internal/viewtoken"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// Version is the build version, set at link time.
var Version = "dev"

// Config describes one replica.
type Config struct {
	// Token is the API's bearer token.
	Token string
	// Store is the durable state; nil means in memory.
	Store store.Store
	// Profiles are the agent profiles; nil means DevProfiles.
	Profiles engine.Profiles
	Engine   engine.Config
	// Workspaces are the repositories sessions can work on; nil turns the
	// capability off.
	Workspaces *engine.Workspaces
	// Local, when set, runs agents as local processes.
	Local *LocalAgents
	// Kube, when set, runs agents in Kubernetes session sandboxes. Its
	// Sessions field is filled in here.
	Kube *kube.Runtime
	// Blobs is the object store for artifacts; nil turns the capability
	// off. ArtifactCaller names the session behind a request from Hands on
	// the internal port; nil means the Kubernetes runtime's pod identity,
	// and without either nothing can publish.
	Blobs          blob.Store
	ArtifactCaller func(ctx context.Context, r *http.Request) (string, error)
	// Views turns live views on: nil, no session has any.
	Views *Views
	// Harnesses turns /v1/harnesses* and dynamic model discovery on.
	Harnesses *Harnesses
	// ControlURL is where agents reach this deployment's control plane:
	// the API's address followed by controlmcp.Path. Empty, sessions get
	// no control plane and cannot spawn. SetControlURL changes it.
	ControlURL string
	Stream     stream.Options
	Logger     *slog.Logger
}

// Harnesses configures harness login and dynamic ACP model discovery.
type Harnesses struct {
	Broker          harnesses.BrokerClient
	Creds           harnesscreds.Store
	RefreshInterval time.Duration
}

// Views is what live views need: a key to sign viewer tokens with and the
// address of the stream proxy that honours them.
type Views struct {
	Signer *viewtoken.Signer
	// StreamURL is the stream proxy as clients reach it, such as
	// wss://stream.example.com. It is never this orchestrator.
	StreamURL string
	// TTL is how long a viewer token lasts; 0 means five minutes. It
	// bounds when a connection may start, not how long it lasts.
	TTL time.Duration
	// Kinds are the kinds of view served; nil means all that exist.
	Kinds []string
	// Sandbox names the sandbox a session runs in; nil reads the name the
	// Kubernetes runtime recorded.
	Sandbox func(s *store.Session) string
	// Now is the clock; tests replace it.
	Now func() time.Time
}

func (v *Views) mint(_ context.Context, s *store.Session, view *store.View) (api.LiveViewToken, error) {
	sandbox, _ := s.Runtime["sandboxName"].(string)
	if v.Sandbox != nil {
		sandbox = v.Sandbox(s)
	}
	if sandbox == "" {
		return api.LiveViewToken{}, engine.NotFound("view", view.ID)
	}
	now, ttl := time.Now(), v.TTL
	if v.Now != nil {
		now = v.Now()
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	token, expires, err := v.Signer.Sign(viewtoken.Claims{View: view.ID, Session: s.ID, Kind: view.Kind, Sandbox: sandbox}, now, ttl)
	if err != nil {
		return api.LiveViewToken{}, err
	}
	return api.LiveViewToken{
		ViewID: view.ID, StreamURL: strings.TrimSuffix(v.StreamURL, "/") + streamproxy.PathPrefix + view.ID,
		Token: token, ExpiresAt: expires.Format(time.RFC3339),
	}, nil
}

// App is a running replica.
type App struct {
	Engine  *engine.Engine
	Handler http.Handler
	// Internal is served on the internal port: the relays' attach endpoint.
	Internal http.Handler
	// Runtime is the in-process runtime, for tests that steer it; nil when
	// agents are local processes.
	Runtime *inprocess.Runtime
	local     *local.Runtime
	store     store.Store
	harnesses *harnesses.Service
	refresh   time.Duration
	leader    func() bool
	log       *slog.Logger
	// synced reports whether the profiles have been listed; nil for
	// profiles that are simply there.
	synced   func() bool
	draining atomic.Bool

	mu          sync.Mutex
	controlURL  string
	refreshStop context.CancelFunc
	refreshWG   sync.WaitGroup
}

// SetControlURL says where agents reach the control plane, for a listener
// whose address is known only once it is up.
func (a *App) SetControlURL(url string) {
	a.mu.Lock()
	a.controlURL = url
	a.mu.Unlock()
}

// controlServers gives a session that may spawn its entry for the control
// plane, with a token of its own. Other sessions get nothing.
func (a *App) controlServers(ctx context.Context, sessionID string) ([]acp.MCPServer, error) {
	a.mu.Lock()
	url := a.controlURL
	a.mu.Unlock()
	if url == "" {
		return nil, nil
	}
	token, err := a.Engine.ControlToken(ctx, sessionID)
	if err != nil || token == "" {
		return nil, err
	}
	return []acp.MCPServer{{
		Type: "http", Name: controlmcp.ServerName, URL: url,
		Headers: []acp.NameValue{{Name: "Authorization", Value: "Bearer " + token}},
	}}, nil
}

// DevSet is a list of profiles of which LeadProfile may answer its
// children's interrupts, which the public profile cannot say.
type DevSet struct{ engine.StaticProfiles }

// ResolvesChildInterrupts implements engine.ChildInterruptPolicy.
func (DevSet) ResolvesChildInterrupts(profile string) bool { return profile == LeadProfile }

// LeadProfile is the development profile that delegates.
const LeadProfile = "lead"

// DevProfiles are the profiles of a deployment without a cluster.
func DevProfiles() DevSet { return DevSet{devStatic()} }

// devStatic is a default profile, one that delegates to it, and one that
// cannot run.
func devStatic() engine.StaticProfiles {
	limits := api.ProfileLimits{
		DefaultRunTimeoutSeconds: 900, MaxRunTimeoutSeconds: 3600,
		DefaultIdleTTLSeconds: 300, MaxIdleTTLSeconds: 1800, MaxLifetimeSeconds: 14400,
	}
	caps := func(name string) agui.AgentCapabilities {
		return agui.AgentCapabilities{
			Identity:  &agui.IdentityCapabilities{Name: name, Type: "scripted-agent"},
			Transport: &agui.TransportCapabilities{Streaming: agui.Ptr(true)},
			// The scripted harness keeps its sessions, so these hibernate.
			Custom: map[string]any{"hibernation": true},
		}
	}
	return engine.StaticProfiles{
		{
			Name: engine.DefaultProfile, Description: "A scripted agent that runs inside the orchestrator.",
			Runnable: true, Capabilities: caps(engine.DefaultProfile), Limits: limits,
			Orchestration: api.ProfileOrchestration{AllowedChildProfiles: []string{}},
		},
		{
			Name: LeadProfile, Description: "A scripted agent that delegates to child sessions and may answer their interrupts.",
			Runnable: true, Capabilities: caps(LeadProfile), Limits: limits,
			Orchestration: api.ProfileOrchestration{AllowSpawn: true, AllowedChildProfiles: []string{engine.DefaultProfile}, MaxChildren: 2},
		},
		{
			Name: "unavailable", Description: "A profile that cannot run, for exercising clients.",
			Runnable: false, Problems: []string{"no sandbox template is configured"},
			Capabilities: caps("unavailable"), Limits: limits,
			Orchestration: api.ProfileOrchestration{AllowedChildProfiles: []string{}},
		},
	}
}

// LocalAgents runs each session's agent as a relay and a harness process on
// this machine, attached through the internal listener.
type LocalAgents struct {
	// Runner is the relay command, such as ["tars-brain-runner", "relay"].
	Runner []string
	// Harness is the ACP harness command.
	Harness []string
	// ResultTool is the result tool command, such as
	// ["tars-brain-runner", "result-tool"].
	ResultTool []string
	// AttachURL is where the relays reach App.Internal, as ws://host:port
	// followed by relay.AttachPath.
	AttachURL string
	// Root holds the sessions' workspaces.
	Root string
	// Env is added to the relays' environment.
	Env []string
}

// New builds a replica. Its agents are fake harnesses inside the process
// unless cfg.Local says otherwise.
func New(cfg Config) *App {
	st := cfg.Store
	if st == nil {
		// The engine's clock is the store's, where the store has one to set.
		var opts []memory.Option
		if cfg.Engine.Now != nil {
			opts = append(opts, memory.WithClock(cfg.Engine.Now))
		}
		st = memory.New(opts...)
	}
	profiles := cfg.Profiles
	if profiles == nil {
		profiles = DevProfiles()
	}
	if cfg.Workspaces != nil {
		cfg.Engine.Workspaces = cfg.Workspaces
	}
	// Every agent here speaks ACP, whose permission requests are interrupts.
	cfg.Engine.Capabilities.Interrupts = true
	cfg.Engine.Capabilities.SessionTrees = true
	cfg.Engine.Capabilities.Artifacts = cfg.Blobs != nil
	if v := cfg.Views; v != nil {
		cfg.Engine.Capabilities.LiveViews = v.Kinds
		if v.Kinds == nil {
			cfg.Engine.Capabilities.LiveViews = []string{engine.ViewVNC, engine.ViewTerminal}
		}
	}
	if cfg.Harnesses != nil {
		cfg.Engine.Capabilities.Harnesses = true
	}
	if cfg.Engine.Logger == nil {
		cfg.Engine.Logger = cfg.Logger
	}
	a := &App{store: st, controlURL: cfg.ControlURL, leader: cfg.Engine.Leader, log: cfg.Logger}
	if a.log == nil {
		a.log = slog.Default()
	}
	var harnessSvc *harnesses.Service
	if h := cfg.Harnesses; h != nil {
		creds := h.Creds
		if creds == nil {
			creds = harnesscreds.NewMemory()
		}
		interval := h.RefreshInterval
		if interval <= 0 {
			interval = time.Hour
		}
		harnessSvc = &harnesses.Service{
			Store:  st,
			Creds:  creds,
			Broker: h.Broker,
			Now:    cfg.Engine.Now,
			Logger: cfg.Logger,
		}
		a.harnesses = harnessSvc
		a.refresh = interval
		if cfg.Kube != nil && cfg.Kube.HarnessCredential == nil {
			cfg.Kube.HarnessCredential = func(ctx context.Context, name string) (*harness.Credential, error) {
				cred, err := creds.Get(ctx, name)
				if errors.Is(err, harnesscreds.ErrNotFound) {
					return nil, store.ErrNotFound
				}
				return cred, err
			}
		}
	}
	if p, ok := profiles.(interface{ Synced() bool }); ok {
		a.synced = p.Synced
	}
	internal := http.NewServeMux()
	// Probes go to the internal port: the API's port answers only the API.
	// Alive is that the process answers: restarting it mends no database.
	internal.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	internal.HandleFunc("GET /readyz", a.readyz)
	var rt engine.Runtime
	if l := cfg.Local; l != nil {
		a.local = &local.Runtime{
			Runner: l.Runner, Harness: l.Harness, ResultTool: l.ResultTool, AttachURL: l.AttachURL, Root: l.Root, Env: l.Env,
			Version: Version, Logger: cfg.Logger,
		}
		rt = a.local
	} else if cfg.Kube != nil {
		rt = cfg.Kube
	} else {
		a.Runtime = &inprocess.Runtime{}
		rt = a.Runtime
	}
	a.Engine = engine.New(st, profiles, rt, cfg.Engine)
	api := &httpapi.Server{Engine: a.Engine, Token: cfg.Token, Backend: "tars", Version: Version, Stream: cfg.Stream, Harnesses: harnessSvc, Logger: cfg.Logger}
	serveAttach := func(backend attach.Backend) {
		internal.Handle("GET "+relay.AttachPath, &attach.Server{
			Backend: waking{Backend: backend, engine: a.Engine}, Servers: a.controlServers, Attach: a.Engine.Attach, Resume: a.Engine.Checkpoint,
			Failed: a.Engine.StartupFailed, Lost: a.Engine.AgentLost, Logger: cfg.Logger,
		})
	}
	switch {
	case a.local != nil:
		a.local.Failed = a.Engine.StartupFailed
		serveAttach(a.local)
	case cfg.Kube != nil:
		k := cfg.Kube
		k.Sessions = sessions{engine: a.Engine, store: st}
		serveAttach(k)
		internal.HandleFunc("POST "+kube.WorkspaceTokenPath, k.WorkspaceToken)
		internal.HandleFunc("POST "+kube.HarnessCredentialPath, k.ServeHarnessCredential)
		internal.HandleFunc("POST "+kube.SessionBundlePath, k.ServeSessionBundle)
		api.Logs = k.Logs
	default:
		a.Runtime.Attach = a.Engine.Attach
		a.Runtime.Rehydrate = a.Engine.Rehydrate
		a.Runtime.Servers = a.controlServers
	}
	if cfg.Blobs != nil {
		svc := &artifacts.Service{Engine: a.Engine, Blobs: cfg.Blobs, Caller: cfg.ArtifactCaller, Logger: cfg.Logger}
		if svc.Caller == nil && cfg.Kube != nil {
			svc.Caller = cfg.Kube.Caller
		}
		if svc.Caller != nil {
			svc.Register(internal)
		}
		api.Download = svc.Download
	}
	if cfg.Views != nil {
		api.Mint = cfg.Views.mint
	}
	control := &controlmcp.Server{Engine: a.Engine, Logs: api.Logs, Version: Version, Logger: cfg.Logger}
	api.Control, api.ControlPath = control.Handler(), controlmcp.Path
	a.Handler, a.Internal = api.Handler(), internal
	return a
}

// waking adds to a backend's setup what a session that hibernated brings
// to its new harness: the session to load, and the conversation in case
// the harness cannot load it.
type waking struct {
	attach.Backend
	engine *engine.Engine
}

func (w waking) Setup(ctx context.Context, sessionID string) (attach.Setup, error) {
	setup, err := w.Backend.Setup(ctx, sessionID)
	if err != nil {
		return setup, err
	}
	before, err := w.engine.Rehydrate(ctx, sessionID)
	if err != nil {
		return setup, err
	}
	if before != nil {
		setup.ACP.Rehydrate, setup.ACP.Seed = before.Link, acplink.Seed(before.Messages)
	}
	return setup, nil
}

// sessions is what the Kubernetes runtime sees of the engine.
type sessions struct {
	engine *engine.Engine
	store  store.Store
}

func (s sessions) GetSession(ctx context.Context, id string) (*store.Session, error) {
	return s.store.GetSession(ctx, id)
}

func (s sessions) Annotate(ctx context.Context, id string, runtime map[string]any) error {
	return s.engine.Annotate(ctx, id, runtime)
}

func (s sessions) AnnotateIf(ctx context.Context, id string, expect, runtime map[string]any) (bool, error) {
	merged := false
	// Under the session's lock, like every change of the engine's; this one
	// touches nothing the engine derives from a session.
	err := s.store.WithSession(ctx, id, func(tx store.SessionTx) error {
		sess := tx.Session()
		if sess == nil {
			return store.ErrNotFound
		}
		if merged = kube.Expected(sess.Runtime, expect); !merged {
			return nil
		}
		next := make(map[string]any, len(sess.Runtime)+len(runtime))
		for k, v := range sess.Runtime {
			next[k] = v
		}
		for k, v := range runtime {
			next[k] = v
		}
		sess.Runtime = next
		tx.PutSession(sess)
		return nil
	})
	return merged && err == nil, err
}

// readyz answers the readiness probe: a replica takes requests while it is
// not shutting down, its profiles have been listed and its store answers.
func (a *App) readyz(w http.ResponseWriter, r *http.Request) {
	why := ""
	switch {
	case a.draining.Load():
		why = "shutting down"
	case a.synced != nil && !a.synced():
		why = "profiles and warm pools are not listed yet"
	default:
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if _, _, err := a.store.FleetWatermark(ctx); err != nil {
			a.log.Warn("not ready: the store does not answer", "error", err)
			why = "the store does not answer"
		}
	}
	if why != "" {
		http.Error(w, why, http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// Drain makes the replica answer its readiness probe with no, so that it is
// sent no new requests while it finishes those it has.
func (a *App) Drain() { a.draining.Store(true) }

// Start runs the engine's loops and, when configured, leader-elected
// periodic harness model catalog refresh.
func (a *App) Start() {
	a.Engine.Start()
	if a.harnesses != nil && a.refresh > 0 {
		ctx, cancel := context.WithCancel(context.Background())
		a.mu.Lock()
		a.refreshStop = cancel
		a.mu.Unlock()
		a.refreshWG.Add(1)
		go func() {
			defer a.refreshWG.Done()
			ticker := time.NewTicker(a.refresh)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if a.leader == nil || a.leader() {
						a.harnesses.RefreshAll(ctx)
					}
				}
			}
		}()
	}
}

// Abort ends the replica as a crash would: nothing is stored, and agents
// are cut off without a word. Tests use it to play one out.
func (a *App) Abort() {
	a.stopRefresh()
	a.Engine.Abort()
	a.store.Close()
}

// Stop stops the engine and its agents. The store stays open: requests
// still under way read and write it until Close.
func (a *App) Stop() {
	a.stopRefresh()
	a.Engine.Stop()
	if a.local != nil {
		a.local.Close()
	}
}

func (a *App) stopRefresh() {
	a.mu.Lock()
	cancel := a.refreshStop
	a.refreshStop = nil
	a.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	a.refreshWG.Wait()
}

// Close stops the engine and closes the store. Whatever serves Handler and
// Internal must have stopped before.
func (a *App) Close() {
	a.Stop()
	a.store.Close()
}
