// Package engine owns every session's state machine: admission, runs, the
// three lifecycle clocks, cancellation and close.
//
// The engine never talks to a sandbox. API requests change rows and queue
// commands under the session lock; the replica holding a session's agent link
// runs a worker that acts on them and appends the agent's events.
package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/b0bby31/tars/internal/bridge"
	"github.com/b0bby31/tars/internal/ids"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// Error is a failure with a place in the API's error table.
type Error struct {
	Status  int
	Code    string
	Message string
	Details map[string]any
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

// Errorf builds an Error.
func Errorf(status int, code, format string, args ...any) *Error {
	return &Error{Status: status, Code: code, Message: fmt.Sprintf(format, args...)}
}

func invalid(format string, args ...any) *Error {
	return Errorf(http.StatusUnprocessableEntity, api.CodeInvalidInput, format, args...)
}

func unsupported(what string) *Error {
	return Errorf(http.StatusNotImplemented, api.CodeCapabilityUnsupported, "%s is not supported by this backend", what)
}

// NotFound is the error for a missing resource.
func NotFound(what, id string) *Error {
	return Errorf(http.StatusNotFound, api.CodeNotFound, "%s %q not found", what, id)
}

// Run error codes TARS adds to the two the API defines.
const (
	RunErrorStartupFailed = "STARTUP_FAILED"
	RunErrorAgent         = "AGENT_ERROR"
	RunErrorAgentLost     = "AGENT_LOST"
)

// Profiles resolves agent profiles.
type Profiles interface {
	Get(name string) (api.Profile, bool)
	// List returns every profile, sorted by name.
	List() []api.Profile
}

// StaticProfiles is a fixed profile set.
type StaticProfiles []api.Profile

// Get implements Profiles.
func (p StaticProfiles) Get(name string) (api.Profile, bool) {
	for _, profile := range p {
		if profile.Name == name {
			return profile, true
		}
	}
	return api.Profile{}, false
}

// List implements Profiles.
func (p StaticProfiles) List() []api.Profile {
	out := append([]api.Profile(nil), p...)
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Capabilities are the feature flags of this build and deployment.
type Capabilities struct {
	SessionTrees bool
	Hibernation  bool
	Interrupts   bool
	Workspaces   bool
	Artifacts    bool
	Harnesses    bool
	LiveViews    []string
}

// Runtime provides the place a session's agent runs.
type Runtime interface {
	// Provision starts an agent for the session. The agent's link reaches the
	// engine later through Attach. An error fails the session's startup.
	Provision(ctx context.Context, s *store.Session) error
	// Release frees whatever the session holds. It is idempotent.
	Release(ctx context.Context, sessionID string) error
}

// Config tunes an Engine. Zero values take the defaults.
type Config struct {
	Capabilities Capabilities
	// Workspaces are the repositories sessions can work on. Setting it
	// turns the workspaces capability on.
	Workspaces *Workspaces
	// DefaultHarness is used when neither the request nor the profile
	// names a harness. Empty means DefaultHarness constant.
	DefaultHarness string
	// MaxActiveSessions caps sessions holding compute; 0 means no cap.
	MaxActiveSessions int
	// MaxQueuedSessions caps the admission queue; 0 means no cap.
	MaxQueuedSessions int
	// CancelGrace is how long a cancelled or timed-out turn may keep going
	// before its run is closed regardless.
	CancelGrace time.Duration
	// StopTimeout is how long an agent may ignore a cancel before its
	// session fails.
	StopTimeout time.Duration
	// InterruptTTL is how long an interrupt can be resolved; afterwards it
	// can only be abandoned. Zero means for as long as the session lives.
	InterruptTTL time.Duration
	// MaxArtifactBytes and MaxArtifacts bound what one session may keep.
	MaxArtifactBytes int64
	MaxArtifacts     int
	// RelayGrace is how long a session waits for an agent whose connection
	// dropped to attach again before it is given up as lost.
	RelayGrace time.Duration
	// Leader, when set, says whether this replica does the work only one
	// replica should: reaping and pruning. Nil means it always does.
	Leader func() bool
	// StartupTimeout is how long a session may stay in starting.
	StartupTimeout time.Duration
	// StartLease is how long a replica's claim on a session it is starting
	// holds without being renewed. After that another replica starts the
	// session in its place.
	StartLease time.Duration
	// SuspendRetry is how long after a suspension that did not happen it
	// is asked for again, and how long one attempt may take.
	SuspendRetry time.Duration
	// ReapInterval is how often lifecycle deadlines are checked.
	ReapInterval time.Duration
	// PollInterval is the backstop for missed wake-ups.
	PollInterval time.Duration
	// FlushInterval is how long agent events are gathered into one write.
	FlushInterval time.Duration
	// IdempotencyTTL is how long an Idempotency-Key is remembered.
	IdempotencyTTL time.Duration
	// NoAdmission keeps this replica from admitting sessions, so their
	// agents run on other replicas.
	NoAdmission bool
	// EventRetention and SessionRetention are how long after a session
	// closed its events, and the session itself, are kept. FleetRetention is
	// how long fleet events are kept. Zero keeps them for ever.
	EventRetention   time.Duration
	SessionRetention time.Duration
	FleetRetention   time.Duration
	// PruneInterval is how often retention is applied.
	PruneInterval time.Duration
	Logger        *slog.Logger
	// Now is the clock; tests replace it.
	Now func() time.Time
}

func (c *Config) defaults() {
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&c.CancelGrace, 10*time.Second)
	def(&c.StopTimeout, 2*time.Minute)
	if c.MaxArtifactBytes <= 0 {
		c.MaxArtifactBytes = DefaultMaxArtifactBytes
	}
	if c.MaxArtifacts <= 0 {
		c.MaxArtifacts = DefaultMaxArtifacts
	}
	def(&c.RelayGrace, time.Minute)
	def(&c.StartupTimeout, 5*time.Minute)
	def(&c.StartLease, 15*time.Second)
	def(&c.SuspendRetry, 30*time.Second)
	def(&c.ReapInterval, time.Second)
	def(&c.PollInterval, 2*time.Second)
	def(&c.FlushInterval, 20*time.Millisecond)
	def(&c.IdempotencyTTL, 24*time.Hour)
	def(&c.PruneInterval, 10*time.Minute)
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Now == nil {
		c.Now = time.Now
	}
}

// Engine is the session engine of one replica.
type Engine struct {
	cfg Config
	// id names this replica in the claims it puts on what it starts.
	id       string
	store    store.Store
	profiles Profiles
	runtime  Runtime
	log      *slog.Logger

	mu      sync.Mutex
	workers map[string]*worker
	// hibernating are the sessions being put to sleep right now.
	hibernating map[string]bool
	// starting are the sessions this replica is starting right now.
	starting map[string]*startWatch
	stopped  bool
	// crashed is set by Abort: nothing is given up in an orderly way.
	crashed atomic.Bool

	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup // the loops
	workersWG sync.WaitGroup
}

// New builds an engine. Call Start to run its loops.
func New(st store.Store, profiles Profiles, rt Runtime, cfg Config) *Engine {
	cfg.defaults()
	// Sessions hibernate where the runtime can take compute away and
	// bring it back.
	_, cfg.Capabilities.Hibernation = rt.(Suspender)
	ctx, cancel := context.WithCancel(context.Background())
	return &Engine{cfg: cfg, id: ids.New("replica"), store: st, profiles: profiles, runtime: rt, log: cfg.Logger,
		workers: map[string]*worker{}, hibernating: map[string]bool{}, starting: map[string]*startWatch{}, ctx: ctx, cancel: cancel}
}

// Store returns the engine's store.
func (e *Engine) Store() store.Store { return e.store }

// Profiles returns the engine's profile source.
func (e *Engine) Profiles() Profiles { return e.profiles }

// Capabilities returns the feature flags.
func (e *Engine) Capabilities() Capabilities {
	caps := e.cfg.Capabilities
	caps.Workspaces = e.cfg.Workspaces != nil
	return caps
}

func (e *Engine) now() time.Time { return e.cfg.Now().UTC() }

// Start runs the admission and lifecycle loops until Stop.
func (e *Engine) Start() {
	if !e.cfg.NoAdmission {
		e.wg.Add(1)
		e.loop(store.TopicAdmission, e.cfg.PollInterval, e.admit)
	}
	// Reaping and pruning are for one replica at a time. Both re-check under
	// the session lock, so the overlap a change of leader allows is harmless.
	leading := func(fn func(context.Context)) func(context.Context) {
		return func(ctx context.Context) {
			if e.cfg.Leader == nil || e.cfg.Leader() {
				fn(ctx)
			}
		}
	}
	e.wg.Add(2)
	e.loop("", e.cfg.ReapInterval, leading(e.reap))
	e.loop("", e.cfg.PruneInterval, leading(e.prune))
}

// loop calls fn on every wake-up of topic and at least every interval.
func (e *Engine) loop(topic string, interval time.Duration, fn func(context.Context)) {
	var wake <-chan struct{}
	stop := func() {}
	if topic != "" {
		wake, stop = e.store.Subscribe(topic)
	}
	go func() {
		defer e.wg.Done()
		defer stop()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			fn(e.ctx)
			select {
			case <-e.ctx.Done():
				return
			case <-wake:
			case <-ticker.C:
			}
		}
	}()
}

// Holds reports whether this replica holds the session's agent link.
func (e *Engine) Holds(sessionID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.workers[sessionID] != nil
}

// Stop ends the replica's part in every session, as a shutdown does: each
// worker stores what it has, notes that its link is gone and lets its agent
// attach elsewhere. Then the loops end.
func (e *Engine) Stop() { e.stop(true) }

// Abort ends the replica the way a crash would: links are cut without a
// word and nothing is stored.
func (e *Engine) Abort() { e.stop(false) }

func (e *Engine) stop(graceful bool) {
	e.mu.Lock()
	e.stopped = true
	workers := make([]*worker, 0, len(e.workers))
	for _, w := range e.workers {
		workers = append(workers, w)
	}
	e.mu.Unlock()
	if !graceful {
		e.crashed.Store(true)
		e.cancel()
	}
	for _, w := range workers {
		w.aborted.Store(!graceful)
		w.leaving.Store(graceful)
		w.shutdown()
	}
	e.workersWG.Wait()
	e.cancel()
	e.wg.Wait()
}

// errFenced means another writer has taken the session over.
var errFenced = errors.New("engine: session is owned by another writer")

// txn is one state change on a session: the transaction, the session row and
// the moment it happens.
type txn struct {
	e   *Engine
	tx  store.SessionTx
	s   *store.Session
	now time.Time
	// orig is the session as it was, to tell what changed.
	orig  *store.Session
	dirty bool
	red   *bridge.Reducer
	// after runs once the change has committed.
	after []func()
	// keepChildren stops the end of this session from ending its children.
	keepChildren bool
}

// update runs fn as one state change. fn sees a nil session when it does not
// exist. Effects registered with t.later run after a successful commit.
func (e *Engine) update(ctx context.Context, sessionID string, fn func(t *txn) error) error {
	var after []func()
	err := e.store.WithSession(ctx, sessionID, func(tx store.SessionTx) error {
		t := &txn{e: e, tx: tx, s: tx.Session(), now: e.now()}
		t.orig = t.s.Clone()
		if err := fn(t); err != nil {
			return err
		}
		if err := t.finish(); err != nil {
			return err
		}
		after = t.after
		return nil
	})
	if err != nil {
		return err
	}
	for _, f := range after {
		f()
	}
	return nil
}

func (t *txn) later(f func()) { t.after = append(t.after, f) }

func msOf(t time.Time) *int64 { return agui.Ptr(t.UnixMilli()) }

// rfc3339 formats a REST timestamp, with milliseconds.
func rfc3339(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

// release frees a session's compute and lets the next one in.
func (e *Engine) release(sessionID string) {
	e.mu.Lock()
	w := e.workers[sessionID]
	e.mu.Unlock()
	if w != nil {
		w.shutdown()
	}
	e.mu.Lock()
	if e.stopped {
		e.mu.Unlock()
		return
	}
	e.wg.Add(1)
	e.mu.Unlock()
	go func() {
		defer e.wg.Done()
		if err := e.runtime.Release(context.WithoutCancel(e.ctx), sessionID); err != nil {
			e.log.Warn("release failed", "session", sessionID, "error", err)
		}
		e.store.Wake(store.TopicAdmission)
	}()
}
