package engine_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/memory"
	"github.com/b0bby31/tars/internal/store/postgres/pgtest"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// cluster stands for what outlives a replica: one sandbox per session,
// whose agent attaches to whichever replica takes it.
type cluster struct {
	mu        sync.Mutex
	sandboxes map[string]bool
	created   int
	replicas  []*replica
	// starter is the replica whose Provision was called first. For that
	// call alone, before runs ahead of the sandbox's creation and after
	// once it is there; an error from either is what Provision returns.
	starter       *replica
	before, after func(ctx context.Context) error
	// boot is closed when sandboxes may come up.
	boot chan struct{}
	stop chan struct{}
}

// replica is one engine and its view of the cluster.
type replica struct {
	c *cluster
	e *engine.Engine
	// provisions counts calls of Provision.
	provisions atomic.Int32
}

func (r *replica) Provision(ctx context.Context, s *store.Session) error {
	r.provisions.Add(1)
	c := r.c
	c.mu.Lock()
	first := c.starter == nil
	if first {
		c.starter = r
	}
	c.mu.Unlock()
	if first && c.before != nil {
		if err := c.before(ctx); err != nil {
			return err
		}
	}
	c.mu.Lock()
	if !c.sandboxes[s.ID] {
		// One that is there already is taken over, as a SandboxClaim is.
		c.sandboxes[s.ID] = true
		c.created++
		go c.sandbox(s.ID)
	}
	c.mu.Unlock()
	if first && c.after != nil {
		return c.after(ctx)
	}
	return nil
}

func (r *replica) Release(context.Context, string) error { return nil }

// sandbox attaches the session's agent to a replica, trying them in turn
// until one takes it.
func (c *cluster) sandbox(sessionID string) {
	select {
	case <-c.boot:
	case <-c.stop:
		return
	}
	for {
		for _, r := range c.replicas {
			link := &stubLink{signals: make(chan engine.Signal, 64), closed: make(chan struct{}), play: func(engine.Turn) []engine.Signal {
				return []engine.Signal{{Events: say("m1", "hi")}, {End: &engine.TurnEnd{}}}
			}}
			if r.e.Attach(context.Background(), sessionID, link) == nil {
				return
			}
		}
		select {
		case <-c.stop:
			return
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// startLease is short, so that a claim nobody renews runs out soon.
const startLease = 150 * time.Millisecond

// newCluster makes two replicas on one store; begin starts them, submits
// the first run of session "s" and returns the replica that provisions it
// first and the other one.
func newCluster(t *testing.T, st store.Store) (h *harness, c *cluster, begin func() (starter, other *replica)) {
	t.Helper()
	c = &cluster{sandboxes: map[string]bool{}, boot: make(chan struct{}), stop: make(chan struct{})}
	t.Cleanup(func() { close(c.stop) })
	for range 2 {
		r := &replica{c: c}
		r.e = engine.New(st, profiles(), r, engine.Config{
			StartLease: startLease, StartupTimeout: 3 * time.Second,
			ReapInterval: 20 * time.Millisecond, PollInterval: 30 * time.Millisecond, FlushInterval: 2 * time.Millisecond,
		})
		c.replicas = append(c.replicas, r)
	}
	h = &harness{t: t, e: c.replicas[0].e, st: st, ctx: context.Background()}
	return h, c, func() (*replica, *replica) {
		for _, r := range c.replicas {
			r.e.Start()
			t.Cleanup(r.e.Stop)
		}
		h.mustSubmit(body("s", "r1", "hello", map[string]any{"idleTtlSeconds": 60}))
		var starter *replica
		h.eventually("a replica to provision the session", func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			starter = c.starter
			return starter != nil
		})
		if starter == c.replicas[0] {
			return starter, c.replicas[1]
		}
		return starter, c.replicas[0]
	}
}

// onStores runs a test on the memory store and, when there is one, on
// PostgreSQL.
func onStores(t *testing.T, test func(t *testing.T, st store.Store)) {
	t.Run("memory", func(t *testing.T) { test(t, memory.New()) })
	t.Run("postgres", func(t *testing.T) {
		st := pgtest.Open(t)
		t.Cleanup(st.Close)
		test(t, st)
	})
}

// untilStopped blocks like a request that is not answered.
func untilStopped(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

// startedOnce checks that the session's run ran, once, on one sandbox.
func (h *harness) startedOnce(c *cluster) {
	h.t.Helper()
	h.eventually("the run to end", func() bool { return h.run("s", "r1").FinishedAt != nil })
	if r := h.run("s", "r1"); r.Status != api.RunStatusSucceeded {
		h.t.Fatalf("the run is %s: %+v; the session: %s", r.Status, r.Error, h.session("s").ErrorMessage)
	}
	started := 0
	for _, ev := range h.events("s") {
		if ev == string(agui.EventTypeRunStarted) {
			started++
		}
	}
	c.mu.Lock()
	created := c.created
	c.mu.Unlock()
	if started != 1 || created != 1 {
		h.t.Fatalf("the run started %d times on %d sandboxes, want one of each", started, created)
	}
	if s := h.waitStatus("s", api.SessionStatusIdle); s.ErrorMessage != "" {
		h.t.Fatalf("the session failed: %s", s.ErrorMessage)
	}
}

// TestStartIsTakenOverBeforeTheSandboxExists: the replica that admitted a
// session goes away before it has asked for the sandbox. Another replica
// starts the session, rather than leave it for the startup timeout to fail:
// at once when the first one stopped, after its claim ran out when it died.
func TestStartIsTakenOverBeforeTheSandboxExists(t *testing.T) {
	for name, leave := range map[string]func(*engine.Engine){"stop": (*engine.Engine).Stop, "crash": (*engine.Engine).Abort} {
		t.Run(name, func(t *testing.T) {
			onStores(t, func(t *testing.T, st store.Store) {
				h, c, begin := newCluster(t, st)
				c.before = untilStopped
				close(c.boot)
				first, second := begin()
				leave(first.e)
				h.startedOnce(c)
				if first.provisions.Load() != 1 || second.provisions.Load() != 1 {
					t.Fatalf("provisioned %d and %d times, want once each", first.provisions.Load(), second.provisions.Load())
				}
			})
		})
	}
}

// TestStartIsTakenOverWhenTheAnswerWasLost: the sandbox was created, and
// the replica that asked for it stopped before it heard so. The replica
// that takes the start over finds the sandbox there and takes that over
// too: one sandbox, and the run starts once.
func TestStartIsTakenOverWhenTheAnswerWasLost(t *testing.T) {
	onStores(t, func(t *testing.T, st store.Store) {
		h, c, begin := newCluster(t, st)
		c.after = untilStopped
		first, second := begin()
		first.e.Stop()
		h.eventually("the other replica to provision", func() bool { return second.provisions.Load() > 0 })
		close(c.boot)
		h.startedOnce(c)
		if n := second.provisions.Load(); n != 1 {
			t.Fatalf("the replica that took over provisioned %d times", n)
		}
	})
}

// TestStartIsNotTakenOverFromAReplicaThatIsThere: a start that takes
// longer than the claim on it holds stays with the replica that is seeing
// it through, both while it provisions and while it waits for the agent.
func TestStartIsNotTakenOverFromAReplicaThatIsThere(t *testing.T) {
	onStores(t, func(t *testing.T, st store.Store) {
		h, c, begin := newCluster(t, st)
		slow := func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(3 * startLease):
				return nil
			}
		}
		c.before = slow
		_, second := begin()
		h.eventually("the sandbox", func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			return c.created > 0
		})
		_ = slow(h.ctx) // the sandbox takes its time too
		close(c.boot)
		h.startedOnce(c)
		if n := second.provisions.Load(); n != 0 {
			t.Fatalf("the other replica provisioned %d times", n)
		}
	})
}
