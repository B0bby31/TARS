package engine_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/memory"
	"github.com/b0bby31/tars/pkg/api"
)

// sleeper is a stub runtime that suspends, and tells what it was asked to
// do in which order.
type sleeper struct {
	stubRuntime
	mu      sync.Mutex
	calls   []string
	suspend func(n int) error // n counts from 1
	// suspendCtx, when set, is suspend with the context it was called with.
	suspendCtx func(ctx context.Context, n int) error
	asked      int
}

func (r *sleeper) note(call string) {
	r.mu.Lock()
	r.calls = append(r.calls, call)
	r.mu.Unlock()
}

func (r *sleeper) said() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.calls, " ")
}

func (r *sleeper) Provision(ctx context.Context, s *store.Session) error {
	r.note("provision")
	return r.stubRuntime.Provision(ctx, s)
}

func (r *sleeper) Suspend(ctx context.Context, _ string) error {
	r.mu.Lock()
	r.asked++
	n := r.asked
	r.mu.Unlock()
	var err error
	switch {
	case r.suspendCtx != nil:
		err = r.suspendCtx(ctx, n)
	case r.suspend != nil:
		err = r.suspend(n)
	}
	if err != nil {
		r.note("suspend-failed")
	} else {
		r.note("suspend")
	}
	return err
}

func newSleeper(t *testing.T, retry time.Duration, suspend func(int) error) (*harness, *sleeper) {
	t.Helper()
	rt := &sleeper{suspend: suspend}
	rt.play = func(turn engine.Turn) []engine.Signal {
		return []engine.Signal{{Events: say("m-"+turn.RunID, "ok")}, {End: &engine.TurnEnd{}}}
	}
	ps := profiles()
	ps[0].Capabilities.Custom = map[string]any{"hibernation": true}
	st := memory.New()
	e := engine.New(st, ps, rt, engine.Config{
		ReapInterval: 20 * time.Millisecond, PollInterval: 100 * time.Millisecond, FlushInterval: 2 * time.Millisecond, SuspendRetry: retry,
	})
	rt.attach = e.Attach
	e.Start()
	t.Cleanup(e.Stop)
	return &harness{t: t, e: e, st: st, ctx: context.Background()}, rt
}

var nap = map[string]any{"onIdle": "hibernate", "idleTtlSeconds": 1}

// TestSuspensionIsRetried: a suspension the runtime could not do is asked
// for again, and then no more.
func TestSuspensionIsRetried(t *testing.T) {
	h, rt := newSleeper(t, 100*time.Millisecond, func(n int) error {
		if n < 3 {
			return errors.New("the API server is away")
		}
		return nil
	})
	h.mustSubmit(body("s", "r1", "go", nap))
	h.waitStatus("s", api.SessionStatusHibernated)
	h.eventually("the suspension to go through", func() bool { return strings.HasSuffix(rt.said(), " suspend") })
	time.Sleep(300 * time.Millisecond)
	if got := rt.said(); got != "provision suspend-failed suspend-failed suspend" {
		t.Fatalf("the runtime was asked: %s", got)
	}
}

// TestWakingCompletesALostSuspension: a session that wakes before its
// suspension happened is suspended first, so that it starts with a new
// agent and never with what is left of the old one.
func TestWakingCompletesALostSuspension(t *testing.T) {
	h, rt := newSleeper(t, time.Hour, func(n int) error {
		if n == 1 {
			return errors.New("the API server is away")
		}
		return nil
	})
	h.mustSubmit(body("s", "r1", "go", nap))
	h.waitStatus("s", api.SessionStatusHibernated)
	h.eventually("the suspension to fail", func() bool { return strings.HasSuffix(rt.said(), "suspend-failed") })
	h.mustSubmit(body("s", "r2", "again", nil, h.messages("s")...))
	h.waitRun("s", "r2", api.RunStatusSucceeded)
	if got := rt.said(); got != "provision suspend-failed suspend provision" {
		t.Fatalf("the runtime was asked: %s", got)
	}
}

// TestWakingWaitsForTheSuspension: a run that arrives while the compute is
// being taken away is accepted at once and starts only after that is done.
func TestWakingWaitsForTheSuspension(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{})
	h, rt := newSleeper(t, time.Hour, func(int) error {
		close(entered)
		<-release
		return nil
	})
	h.mustSubmit(body("s", "r1", "go", nap))
	<-entered
	h.mustSubmit(body("s", "r2", "again", nil, h.messages("s")...))
	time.Sleep(300 * time.Millisecond) // several admission rounds
	if got := h.session("s").Status; got != api.SessionStatusQueued {
		t.Fatalf("while its compute is being suspended the session is %s", got)
	}
	if got := rt.said(); got != "provision" {
		t.Fatalf("before the suspension ended the runtime was asked: %s", got)
	}
	close(release)
	h.waitRun("s", "r2", api.RunStatusSucceeded)
	if got := rt.said(); got != "provision suspend provision" {
		t.Fatalf("the runtime was asked: %s", got)
	}
}

// TestHibernationIsTheProfilesToOffer: a runtime that can suspend is not
// enough; the profile's sandboxes must keep what a session needs.
func TestHibernationIsTheProfilesToOffer(t *testing.T) {
	h := newHarness(t, nil) // its runtime suspends, its profile does not say so
	if !h.e.Capabilities().Hibernation {
		t.Fatal("hibernation is not advertised")
	}
	_, err := h.submit(body("s", "r1", "go", nap))
	wantCode(t, err, http.StatusUnprocessableEntity, api.CodeInvalidInput)
	h.mustSubmit(body("s", "r1", "go", map[string]any{"onIdle": "close"}))
}

// TestCancelledWakeSleepsOn: a hibernated session whose waking run is
// cancelled before it was let in goes back to sleep instead of taking a
// sandbox it has no run for.
func TestCancelledWakeSleepsOn(t *testing.T) {
	h, rt := newSleeper(t, time.Hour, nil)
	h.mustSubmit(body("s", "r1", "go", nap))
	h.waitStatus("s", api.SessionStatusHibernated)
	h.eventually("the suspension", func() bool { return rt.said() == "provision suspend" })

	// Admission is busy: the wake waits in the queue.
	entered, release := make(chan struct{}), make(chan struct{})
	go func() {
		_ = h.st.WithAdmission(h.ctx, func() error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	var once sync.Once
	free := func() { once.Do(func() { close(release) }) }
	defer free()
	sub := h.mustSubmit(body("s", "r2", "again", nil, h.messages("s")...))
	if sub.Session.Status != api.SessionStatusQueued {
		t.Fatalf("a waking session is %s", sub.Session.Status)
	}
	s, r, err := h.e.Cancel(h.ctx, "s", "r2")
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != api.RunStatusCancelled || s.Status != api.SessionStatusHibernated || s.ActiveRunID != "" {
		t.Fatalf("after the cancel: run %s, session %s", r.Status, s.Status)
	}
	free()
	time.Sleep(300 * time.Millisecond) // several admission rounds
	if got := h.session("s").Status; got != api.SessionStatusHibernated {
		t.Fatalf("the session is %s", got)
	}
	if got := rt.said(); got != "provision suspend" {
		t.Fatalf("a sandbox was asked for with nothing to run: %s", got)
	}
	// It still wakes for a run that stays.
	h.mustSubmit(body("s", "r3", "once more", nil, h.messages("s")...))
	h.waitRun("s", "r3", api.RunStatusSucceeded)
}

// countingStore counts the calls for the admission lock.
type countingStore struct {
	store.Store
	admissions atomic.Int32
}

func (c *countingStore) WithAdmission(ctx context.Context, fn func() error) error {
	c.admissions.Add(1)
	return c.Store.WithAdmission(ctx, fn)
}

// TestSlowSuspensionHoldsAdmissionOnlySoLong: a suspension the runtime does
// not finish is given up after SuspendRetry, so that admission goes on, and
// while it lasts the reaper does not pile further attempts up behind it.
func TestSlowSuspensionHoldsAdmissionOnlySoLong(t *testing.T) {
	const retry = 400 * time.Millisecond
	st := &countingStore{Store: memory.New()}
	rt := &sleeper{}
	rt.play = func(turn engine.Turn) []engine.Signal {
		return []engine.Signal{{Events: say("m-"+turn.RunID, "ok")}, {End: &engine.TurnEnd{}}}
	}
	entered, over := make(chan struct{}, 16), make(chan struct{})
	rt.suspendCtx = func(ctx context.Context, n int) error {
		if n > 1 {
			return nil
		}
		entered <- struct{}{}
		select { // a runtime that does not answer
		case <-ctx.Done():
			return ctx.Err()
		case <-over:
			return errors.New("the test is over")
		}
	}
	ps := profiles()
	ps[0].Capabilities.Custom = map[string]any{"hibernation": true}
	e := engine.New(st, ps, rt, engine.Config{
		ReapInterval: 20 * time.Millisecond, PollInterval: time.Hour, FlushInterval: 2 * time.Millisecond, SuspendRetry: retry,
	})
	rt.attach = e.Attach
	e.Start()
	t.Cleanup(e.Stop)
	t.Cleanup(func() { close(over) })
	h := &harness{t: t, e: e, st: st, ctx: context.Background()}

	h.mustSubmit(body("s", "r1", "go", nap))
	<-entered
	before := st.admissions.Load()
	asked := time.Now()
	// Another session arrives while the lock is held for the suspension.
	h.mustSubmit(body("other", "r1", "go", nil))
	h.waitRun("other", "r1", api.RunStatusSucceeded)
	if waited := time.Since(asked); waited > retry+2*time.Second {
		t.Fatalf("admission waited %s for a suspension that does not end", waited)
	}
	// One call is the admission loop's, woken by the new session. The reaper
	// found the session due some twenty times meanwhile.
	if n := st.admissions.Load() - before; n > 3 {
		t.Fatalf("the admission lock was asked for %d times while one suspension held it", n)
	}
	// It is asked for again, and then goes through.
	h.eventually("the suspension to go through", func() bool { return strings.HasSuffix(rt.said(), " suspend") })
}
