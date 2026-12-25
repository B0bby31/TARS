package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/internal/runtime/inprocess"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/memory"
	"github.com/b0bby31/tars/internal/store/postgres/pgtest"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// TestStopLeavesStartingSessionsAlone: a replica that shuts down while it
// provisions a session fails nothing; the session is another replica's to
// start, or the reaper's to give up on.
func TestStopLeavesStartingSessionsAlone(t *testing.T) {
	h := newHarness(t, func(_ *engine.Config, rt *inprocess.Runtime) { rt.StartDelay = time.Hour })
	h.mustSubmit(body("s", "r1", "hello", nil))
	h.waitStatus("s", api.SessionStatusStarting)
	h.e.Stop()
	if s := h.session("s"); s.Status != api.SessionStatusStarting {
		t.Fatalf("after Stop the session is %s (%s), want it left starting", s.Status, s.ErrorMessage)
	}
	if r := h.run("s", "r1"); r.Status != api.RunStatusQueued {
		t.Fatalf("after Stop the run is %s", r.Status)
	}
}

// TestRunTimeoutFollowsTheEnginesClock: the worker times a run by the clock
// its deadline was written with, however far that is from the machine's.
func TestRunTimeoutFollowsTheEnginesClock(t *testing.T) {
	h := newHarness(t, func(c *engine.Config, _ *inprocess.Runtime) {
		c.Now = func() time.Time { return time.Now().Add(3 * time.Hour) }
	})
	asked := time.Now()
	h.mustSubmit(body("s", "r1", prompt(fakeharness.Step{Hang: true}), map[string]any{"runTimeoutSeconds": 1}))
	r := h.waitRun("s", "r1", api.RunStatusTimedOut)
	if waited := time.Since(asked); waited < 900*time.Millisecond || waited > 3*time.Second {
		t.Fatalf("the run timed out after %s, want about a second", waited)
	}
	if r.Error == nil || r.Error.Code != api.RunErrorTimeout {
		t.Fatalf("run error %+v", r.Error)
	}
	// The worker ended it, so the agent was told and the session lives on.
	h.waitStatus("s", api.SessionStatusIdle)
}

// slowCount is a store in which a count of the queue is a while old by the
// time it is acted on, as it is when requests arrive together.
type slowCount struct{ store.Store }

func (s slowCount) CountSessions(ctx context.Context, statuses ...api.SessionStatus) (int, error) {
	n, err := s.Store.CountSessions(ctx, statuses...)
	if len(statuses) == 1 && statuses[0] == api.SessionStatusQueued {
		time.Sleep(10 * time.Millisecond)
	}
	return n, err
}

// TestQueueCapHoldsUnderConcurrency: requests arriving together are counted
// one at a time against the admission queue's cap.
func TestQueueCapHoldsUnderConcurrency(t *testing.T) {
	const limit, callers = 2, 24
	st := slowCount{memory.New()}
	rt := &inprocess.Runtime{}
	e := engine.New(st, profiles(), rt, engine.Config{
		MaxActiveSessions: 1, MaxQueuedSessions: limit,
		ReapInterval: 20 * time.Millisecond, PollInterval: 100 * time.Millisecond, FlushInterval: 2 * time.Millisecond,
	})
	rt.Attach = e.Attach
	e.Start()
	t.Cleanup(e.Stop)
	h := &harness{t: t, e: e, st: st, rt: rt, ctx: context.Background()}
	h.mustSubmit(body("holder", "r1", prompt(fakeharness.Step{Hang: true}), nil))
	h.waitStatus("holder", api.SessionStatusRunning)
	var accepted atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := h.submit(body("q"+string(rune('a'+i)), "r1", "hello", nil))
			if err == nil {
				accepted.Add(1)
				return
			}
			var e *engine.Error
			if !errors.As(err, &e) || e.Code != api.CodeConcurrencyLimit {
				t.Errorf("submit: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := accepted.Load(); got != limit {
		t.Fatalf("%d sessions were queued; the cap is %d", got, limit)
	}
}

// TestIdempotentReplayAfterPrune: once retention has removed a session, its
// Idempotency-Key is forgotten with it: the same request starts afresh.
func TestIdempotentReplayAfterPrune(t *testing.T) {
	var ahead atomic.Int64
	now := func() time.Time { return time.Now().Add(time.Duration(ahead.Load())) }
	st := memory.New(memory.WithClock(now))
	rt := &inprocess.Runtime{}
	e := engine.New(st, profiles(), rt, engine.Config{
		ReapInterval: 20 * time.Millisecond, PollInterval: 100 * time.Millisecond, FlushInterval: 2 * time.Millisecond,
		SessionRetention: time.Hour, PruneInterval: 20 * time.Millisecond, Now: now,
	})
	rt.Attach = e.Attach
	e.Start()
	t.Cleanup(e.Stop)
	h := &harness{t: t, e: e, st: st, rt: rt, ctx: context.Background()}

	raw := body("s", "r1", "hello", nil)
	submit := func() (*engine.Submission, error) {
		req, err := engine.ParseRequest(raw)
		if err != nil {
			t.Fatal(err)
		}
		return e.Submit(h.ctx, "", "key-1", req)
	}
	if _, err := submit(); err != nil {
		t.Fatal(err)
	}
	first := h.waitRun("s", "r1", api.RunStatusSucceeded)
	// While the session exists the key answers with the run it made.
	again, err := submit()
	if err != nil || again.Run.Status != api.RunStatusSucceeded || !again.Run.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("a replay before pruning: %+v %v", again, err)
	}
	if _, err := e.Close(h.ctx, "s", true); err != nil {
		t.Fatal(err)
	}
	ahead.Store(int64(2 * time.Hour))
	h.eventually("the session to be pruned", func() bool {
		_, err := st.GetSession(h.ctx, "s")
		return errors.Is(err, store.ErrNotFound)
	})
	fresh, err := submit()
	if err != nil {
		t.Fatalf("the same request after pruning: %v", err)
	}
	if fresh.Run.Status != api.RunStatusQueued || fresh.Session.Status != api.SessionStatusQueued || fresh.Run.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("after pruning the request did not start afresh: session %s run %s", fresh.Session.Status, fresh.Run.Status)
	}
	h.waitRun("s", "r1", api.RunStatusSucceeded)
}

// TestMessagesWaitsForNoWriter: the conversation is read without the
// session's lock, which a worker writing events holds again and again.
func TestMessagesWaitsForNoWriter(t *testing.T) {
	st := pgtest.Open(t)
	rt := &inprocess.Runtime{}
	e := engine.New(st, profiles(), rt, engine.Config{ReapInterval: time.Hour, PollInterval: 100 * time.Millisecond, FlushInterval: 2 * time.Millisecond})
	rt.Attach = e.Attach
	e.Start()
	t.Cleanup(func() {
		e.Stop()
		st.Close()
	})
	h := &harness{t: t, e: e, st: st, rt: rt, ctx: context.Background()}
	h.mustSubmit(body("s", "r1", "hello", nil))
	h.waitRun("s", "r1", api.RunStatusSucceeded)
	h.waitStatus("s", api.SessionStatusIdle)

	locked, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- st.WithSession(context.Background(), "s", func(store.SessionTx) error {
			close(locked)
			<-release
			return nil
		})
	}()
	<-locked
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	snapshot, err := e.Messages(ctx, "s")
	close(release)
	if werr := <-done; werr != nil {
		t.Fatal(werr)
	}
	if err != nil {
		t.Fatalf("reading the conversation while the session is locked: %v", err)
	}
	if len(snapshot.Messages) != 2 || snapshot.Seq != h.session("s").LastTerminalSeq || snapshot.LatestRunID == nil || *snapshot.LatestRunID != "r1" {
		t.Fatalf("snapshot %+v", snapshot)
	}
}

// TestMessagesBoundary: while a run is running the conversation is the one
// before its RUN_STARTED; afterwards, the one at its end.
func TestMessagesBoundary(t *testing.T) {
	h := newHarness(t, nil)
	h.mustSubmit(body("s", "r1", "one", nil))
	h.waitRun("s", "r1", api.RunStatusSucceeded)
	h.waitStatus("s", api.SessionStatusIdle)
	before, err := h.e.Messages(h.ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	h.mustSubmit(body("s", "r2", prompt(fakeharness.Step{Say: "partial"}, fakeharness.Step{Hang: true}), nil, before.Messages...))
	r2 := h.waitRun("s", "r2", api.RunStatusRunning)
	h.eventually("the run's output", func() bool { return len(h.events("s")) >= int(r2.StartSeq)+2 })
	during, err := h.e.Messages(h.ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	if during.Seq != r2.StartSeq-1 || len(during.Messages) != len(before.Messages) || *during.LatestRunID != "r1" {
		t.Fatalf("while r2 runs: seq %d (startSeq %d), %d messages, latest %v", during.Seq, r2.StartSeq, len(during.Messages), *during.LatestRunID)
	}
	if _, _, err := h.e.Cancel(h.ctx, "s", "r2"); err != nil {
		t.Fatal(err)
	}
	h.waitRun("s", "r2", api.RunStatusCancelled)
	after, err := h.e.Messages(h.ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	if after.Seq != h.session("s").LastTerminalSeq || len(after.Messages) != len(before.Messages)+2 || *after.LatestRunID != "r2" {
		t.Fatalf("after r2: seq %d, %d messages, latest %v", after.Seq, len(after.Messages), *after.LatestRunID)
	}
	_, err = h.e.Messages(h.ctx, "nobody")
	wantCode(t, err, http.StatusNotFound, api.CodeNotFound)
}

// handRuntime attaches agents the test plays by hand.
type handRuntime struct {
	attach func(ctx context.Context, sessionID string, link engine.Link) error
	mu     sync.Mutex
	links  map[string]*handLink
}

func (r *handRuntime) Provision(ctx context.Context, s *store.Session) error {
	l := &handLink{stubLink: stubLink{play: func(engine.Turn) []engine.Signal { return nil }, signals: make(chan engine.Signal, 64), closed: make(chan struct{})}}
	r.mu.Lock()
	r.links[s.ID] = l
	r.mu.Unlock()
	return r.attach(ctx, s.ID, l)
}

func (r *handRuntime) Release(context.Context, string) error { return nil }

func (r *handRuntime) link(id string) *handLink {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.links[id]
}

type handLink struct {
	stubLink
	turns, cancels atomic.Int32
	mu             sync.Mutex
	answers        []engine.Answer
}

func (l *handLink) StartTurn(context.Context, engine.Turn) error {
	l.turns.Add(1)
	return nil
}

func (l *handLink) Cancel(context.Context) error {
	l.cancels.Add(1)
	return nil
}

func (l *handLink) Answer(_ context.Context, _ string, a engine.Answer) error {
	l.mu.Lock()
	l.answers = append(l.answers, a)
	l.mu.Unlock()
	return nil
}

func newHandHarness(t *testing.T, st store.Store, poll time.Duration) (*harness, *handRuntime) {
	t.Helper()
	rt := &handRuntime{links: map[string]*handLink{}}
	e := engine.New(st, profiles(), rt, engine.Config{
		Capabilities: engine.Capabilities{Interrupts: true},
		ReapInterval: 20 * time.Millisecond, PollInterval: poll, FlushInterval: 2 * time.Millisecond,
		StopTimeout: 5 * time.Second,
	})
	rt.attach = e.Attach
	e.Start()
	t.Cleanup(e.Stop)
	return &harness{t: t, e: e, st: st, ctx: context.Background()}, rt
}

// interrupt plays a turn up to the question that stops its run, and returns
// the interrupt's id.
func (h *harness) interrupt(rt *handRuntime, session, run string) (*handLink, string) {
	h.t.Helper()
	h.waitRun(session, run, api.RunStatusRunning)
	link := rt.link(session)
	link.signals <- engine.Signal{Events: say("m-"+run, "before")}
	link.signals <- engine.Signal{Ask: &engine.Ask{RequestID: "q-" + run, Interrupt: agui.Interrupt{Reason: "confirmation", Message: "May I?"}}}
	r := h.waitRun(session, run, api.RunStatusInterrupted)
	h.waitStatus(session, api.SessionStatusAwaitingInterrupt)
	return link, r.Outcome.Interrupts[0].ID
}

func resumeBody(thread, run, interrupt, status string, history []agui.Message) []byte {
	raw, _ := json.Marshal(map[string]any{
		"threadId": thread, "runId": run, "messages": history,
		"resume": []any{map[string]any{"interruptId": interrupt, "status": status}},
	})
	return raw
}

// TestTooMuchHeldOutputGivesTheTurnUp: an agent that says more while its
// turn waits for an answer than is kept has the turn stopped, and the run
// that brings the answer says so, rather than have part of it dropped.
func TestTooMuchHeldOutputGivesTheTurnUp(t *testing.T) {
	h, rt := newHandHarness(t, memory.New(), 50*time.Millisecond)
	h.mustSubmit(body("s", "r1", "go", nil))
	link, id := h.interrupt(rt, "s", "r1")

	flood := []agui.Event{{Type: agui.EventTypeTextMessageStart, MessageID: "flood", Role: "assistant"}}
	for len(flood) < 6000 {
		flood = append(flood, agui.Event{Type: agui.EventTypeTextMessageContent, MessageID: "flood", Delta: agui.Text("x")})
	}
	link.signals <- engine.Signal{Events: flood}
	link.signals <- engine.Signal{Events: flood[1:]} // more than is kept
	h.eventually("the agent to be asked to stop", func() bool { return link.cancels.Load() == 1 })
	if got := h.session("s").Status; got != api.SessionStatusAwaitingInterrupt {
		t.Fatalf("the session is %s", got)
	}
	// What the agent goes on to say is not kept; then it stops.
	link.signals <- engine.Signal{Events: flood[1:10]}

	h.mustSubmit(resumeBody("s", "r2", id, "resolved", h.messages("s")))
	time.Sleep(150 * time.Millisecond)
	if got := h.run("s", "r2").Status; got != api.RunStatusQueued {
		t.Fatalf("the resuming run is %s before the agent has stopped", got)
	}
	link.signals <- engine.Signal{End: &engine.TurnEnd{Cancelled: true}}
	r2 := h.waitRun("s", "r2", api.RunStatusFailed)
	if r2.Error == nil || r2.Error.Code != engine.RunErrorAgent || !strings.Contains(r2.Error.Message, "more output") {
		t.Fatalf("the resuming run failed with %+v", r2.Error)
	}
	h.waitStatus("s", api.SessionStatusIdle)
	events := h.events("s")
	if last := events[len(events)-1]; last != "RUN_ERROR" {
		t.Fatalf("the log ends with %s", last)
	}
	// What was kept is a whole prefix: the message it opened is closed.
	var open int
	for _, typ := range events {
		switch typ {
		case "TEXT_MESSAGE_START":
			open++
		case "TEXT_MESSAGE_END":
			open--
		}
	}
	if open != 0 {
		t.Fatalf("%d text messages are left open in %d events", open, len(events))
	}

	// The agent takes the next turn as usual.
	h.mustSubmit(body("s", "r3", "next", nil, h.messages("s")...))
	h.waitRun("s", "r3", api.RunStatusRunning)
	link.signals <- engine.Signal{Events: say("m-r3", "fine")}
	link.signals <- engine.Signal{End: &engine.TurnEnd{}}
	h.waitRun("s", "r3", api.RunStatusSucceeded)
	if got := link.turns.Load(); got != 2 {
		t.Fatalf("the agent was given %d turns, want the first and the third run's", got)
	}
}

// TestCancelledQueuedResumeGivesTheTurnUp: a resuming run cancelled before
// the worker began it leaves a turn nobody will answer. The worker gives it
// up, and the next run starts once the agent has stopped.
func TestCancelledQueuedResumeGivesTheTurnUp(t *testing.T) {
	h, rt := newHandHarness(t, deaf{memory.New()}, 300*time.Millisecond)
	h.mustSubmit(body("s", "r1", "go", nil))
	link, id := h.interrupt(rt, "s", "r1")

	// Accepted and cancelled between two looks of the worker.
	req, err := engine.ParseRequest(resumeBody("s", "r2", id, "resolved", h.messages("s")))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.e.Submit(h.ctx, "", "", req); err != nil {
		t.Fatal(err)
	}
	_, r2, err := h.e.Cancel(h.ctx, "s", "r2")
	if err != nil || r2.Status != api.RunStatusCancelled {
		t.Fatalf("cancel: %v %+v", err, r2)
	}
	h.waitStatus("s", api.SessionStatusIdle)
	h.eventually("the agent to be asked to stop", func() bool { return link.cancels.Load() == 1 })

	h.mustSubmit(body("s", "r3", "next", nil, h.messages("s")...))
	time.Sleep(700 * time.Millisecond) // the worker has looked more than once
	if got := h.run("s", "r3").Status; got != api.RunStatusQueued || link.turns.Load() != 1 {
		t.Fatalf("before the agent stopped its old turn the next run is %s (%d turns given)", got, link.turns.Load())
	}
	link.signals <- engine.Signal{Events: say("late", "dropped")}
	link.signals <- engine.Signal{End: &engine.TurnEnd{Cancelled: true}}
	h.waitRun("s", "r3", api.RunStatusRunning)
	link.signals <- engine.Signal{Events: say("m-r3", "fine")}
	link.signals <- engine.Signal{End: &engine.TurnEnd{}}
	h.waitRun("s", "r3", api.RunStatusSucceeded)
	for _, m := range h.messages("s") {
		if text, _ := agui.TextOf(m.Content); text == "dropped" {
			t.Fatal("output of the turn that was given up reached the conversation")
		}
	}
}

// deaf is a store whose command wake-ups never arrive, so that a worker
// sees what was queued for it only when it next polls.
type deaf struct{ store.Store }

func (d deaf) Subscribe(topic string) (<-chan struct{}, func()) {
	if strings.HasPrefix(topic, store.TopicSessionCommands("")) {
		return nil, func() {}
	}
	return d.Store.Subscribe(topic)
}

// treeProfiles are a profile that spawns and the one it may spawn.
func treeProfiles() engine.StaticProfiles {
	ps := profiles()
	lead := ps[0]
	lead.Name = "lead"
	lead.Orchestration = api.ProfileOrchestration{AllowSpawn: true, AllowedChildProfiles: []string{"default"}, MaxChildren: 3}
	return append(ps, lead)
}

// newTree starts a lead session on st and returns its caller.
func newTree(t *testing.T, st store.Store) (*harness, engine.Caller) {
	t.Helper()
	rt := &inprocess.Runtime{}
	e := engine.New(st, treeProfiles(), rt, engine.Config{
		Capabilities: engine.Capabilities{SessionTrees: true, Interrupts: true},
		ReapInterval: 20 * time.Millisecond, PollInterval: 100 * time.Millisecond, FlushInterval: 2 * time.Millisecond,
	})
	rt.Attach = e.Attach
	e.Start()
	t.Cleanup(e.Stop)
	h := &harness{t: t, e: e, st: st, rt: rt, ctx: context.Background()}
	raw, _ := json.Marshal(map[string]any{
		"threadId": "lead", "runId": "r1", "messages": []any{map[string]any{"id": "u1", "role": "user", "content": "hello"}},
		"forwardedProps": map[string]any{"session": map[string]any{"profile": "lead"}},
	})
	h.mustSubmit(raw)
	h.waitStatus("lead", api.SessionStatusIdle)
	token, err := e.ControlToken(h.ctx, "lead")
	if err != nil || token == "" {
		t.Fatalf("control token: %q %v", token, err)
	}
	caller, err := e.Authenticate(h.ctx, token)
	if err != nil {
		t.Fatal(err)
	}
	return h, caller
}

func (h *harness) spawn(c engine.Caller, text string) string {
	h.t.Helper()
	sub, err := h.e.Spawn(h.ctx, c, engine.SpawnRequest{Profile: "default", Prompt: text})
	if err != nil {
		h.t.Fatalf("spawn: %v", err)
	}
	return sub.Session.ID
}

// faulty is a store that fails changes to chosen sessions and may be slow
// to list.
type faulty struct {
	store.Store
	mu        sync.Mutex
	fail      map[string]error
	listDelay time.Duration
}

func (f *faulty) WithSession(ctx context.Context, id string, fn func(store.SessionTx) error) error {
	f.mu.Lock()
	err := f.fail[id]
	f.mu.Unlock()
	if err != nil {
		return err
	}
	return f.Store.WithSession(ctx, id, fn)
}

func (f *faulty) ListSessions(ctx context.Context, filter store.SessionFilter, p store.Page) ([]*store.Session, int64, string, error) {
	f.mu.Lock()
	delay := f.listDelay
	f.mu.Unlock()
	if delay > 0 && filter.ParentID != "" {
		time.Sleep(delay)
	}
	return f.Store.ListSessions(ctx, filter, p)
}

// TestCascadingCloseReportsWhatItCouldNotClose: a child that could not be
// closed fails the close that asked for it, and is closed by the next.
func TestCascadingCloseReportsWhatItCouldNotClose(t *testing.T) {
	st := &faulty{Store: memory.New(), fail: map[string]error{}}
	h, caller := newTree(t, st)
	hang := prompt(fakeharness.Step{Hang: true})
	one, two := h.spawn(caller, hang), h.spawn(caller, hang)
	h.waitStatus(one, api.SessionStatusRunning)
	h.waitStatus(two, api.SessionStatusRunning)

	st.mu.Lock()
	st.fail[one] = errors.New("the database is away")
	st.mu.Unlock()
	if _, err := h.e.Close(h.ctx, "lead", true); err == nil || !strings.Contains(err.Error(), one) {
		t.Fatalf("a cascade that left a child open answered %v", err)
	}
	if got := h.session("lead").Status; got != api.SessionStatusClosed {
		t.Fatalf("the parent is %s", got)
	}
	h.waitStatus(two, api.SessionStatusClosed)
	if got := h.session(one).Status; got == api.SessionStatusClosed {
		t.Fatal("the child whose close failed is closed")
	}
	st.mu.Lock()
	delete(st.fail, one)
	st.mu.Unlock()
	if _, err := h.e.Close(h.ctx, "lead", true); err != nil {
		t.Fatalf("closing again: %v", err)
	}
	if got := h.session(one).Status; got != api.SessionStatusClosed {
		t.Fatalf("after closing again the child is %s", got)
	}

	// A caller that has gone does not hold the cascade up.
	h2, caller2 := newTree(t, memory.New())
	kid := h2.spawn(caller2, hang)
	h2.waitStatus(kid, api.SessionStatusRunning)
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := h2.e.Close(gone, "lead", true); !errors.Is(err, context.Canceled) {
		t.Fatalf("a close whose caller has gone answered %v", err)
	}
}

// TestStopWaitsForOrphansToBeClosed: the children of a session that ended
// by itself are closed behind it, and a replica that stops waits for that.
func TestStopWaitsForOrphansToBeClosed(t *testing.T) {
	st := &faulty{Store: memory.New()}
	h, caller := newTree(t, st)
	kid := h.spawn(caller, prompt(fakeharness.Step{Hang: true}))
	h.waitStatus(kid, api.SessionStatusRunning)
	st.mu.Lock()
	st.listDelay = 300 * time.Millisecond
	st.mu.Unlock()
	h.e.AgentLost("lead", errors.New("its sandbox is gone"))
	if got := h.session("lead").Status; got != api.SessionStatusError {
		t.Fatalf("the parent is %s", got)
	}
	h.e.Stop()
	if got := h.session(kid).Status; got != api.SessionStatusClosed {
		t.Fatalf("Stop returned with the orphan %s", got)
	}
}

// TestNoControlTokenForASessionThatIsOver: nothing is minted for, or
// written to, a session that has ended.
func TestNoControlTokenForASessionThatIsOver(t *testing.T) {
	h, _ := newTree(t, memory.New())
	if _, err := h.e.Close(h.ctx, "lead", true); err != nil {
		t.Fatal(err)
	}
	token, err := h.e.ControlToken(h.ctx, "lead")
	wantCode(t, err, http.StatusConflict, api.CodeSessionClosed)
	if token != "" || h.session("lead").ControlTokenHash != "" {
		t.Fatalf("a closed session was given a token: %q, hash %q", token, h.session("lead").ControlTokenHash)
	}
}

// TestWaitRunsReportsEveryChild: a child that stops for an interrupt ends
// the wait, and the answer still says where the others stand.
func TestWaitRunsReportsEveryChild(t *testing.T) {
	h, caller := newTree(t, memory.New())
	asking := prompt(fakeharness.Step{Permission: &fakeharness.PermissionStep{ToolCallID: "tc", Title: "May I?"}})
	one := h.spawn(caller, asking)
	two := h.spawn(caller, prompt(fakeharness.Step{Hang: true}))
	three := h.spawn(caller, "hello")
	h.waitStatus(one, api.SessionStatusAwaitingInterrupt)
	out, done, err := h.e.WaitRuns(h.ctx, caller, []engine.RunRef{{SessionID: one}, {SessionID: two}, {SessionID: three}}, 5*time.Second)
	if err != nil || !done || len(out) != 3 {
		t.Fatalf("waiting: %d reports, done %v, %v", len(out), done, err)
	}
	if out[0].Session.ID != one || len(out[0].Interrupts) != 1 || out[1].Session.ID != two || out[2].Session.ID != three {
		t.Fatalf("reports: %+v", out)
	}

	// A wait ends when the session waiting does.
	waited := make(chan error, 1)
	go func() {
		_, _, err := h.e.WaitRuns(h.ctx, caller, []engine.RunRef{{SessionID: two}}, time.Minute)
		waited <- err
	}()
	time.Sleep(50 * time.Millisecond)
	if _, err := h.e.Close(h.ctx, "lead", false); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-waited:
		wantCode(t, err, http.StatusConflict, api.CodeSessionClosed)
	case <-time.After(5 * time.Second):
		t.Fatal("the wait outlived the session that waits")
	}
}

// TestSpawnCapsIdleTime: a parent asking for more idle time than the child's
// profile allows gets what it allows.
func TestSpawnCapsIdleTime(t *testing.T) {
	h, caller := newTree(t, memory.New())
	sub, err := h.e.Spawn(h.ctx, caller, engine.SpawnRequest{Profile: "default", Prompt: "hello", IdleTTLSeconds: agui.Ptr(int64(1 << 40))})
	if err != nil {
		t.Fatal(err)
	}
	if got := sub.Session.Lifecycle.IdleTTLSeconds; got != 600 {
		t.Fatalf("idleTtlSeconds = %d, want the profile's 600", got)
	}
	_, err = h.e.Spawn(h.ctx, caller, engine.SpawnRequest{Profile: "default", Prompt: "hello", IdleTTLSeconds: agui.Ptr(int64(-1))})
	wantCode(t, err, http.StatusUnprocessableEntity, api.CodeInvalidInput)
}

// TestArtifactsOfASessionThatIsOver: an upload still under way when its
// session ended is not confirmed afterwards, and one never confirmed stops
// counting against the session after a while.
func TestArtifactsOfASessionThatIsOver(t *testing.T) {
	var ahead atomic.Int64
	h := newHarness(t, func(c *engine.Config, _ *inprocess.Runtime) {
		c.MaxArtifacts = 2
		c.Now = func() time.Time { return time.Now().Add(time.Duration(ahead.Load())) }
	})
	h.mustSubmit(body("s", "r1", prompt(fakeharness.Step{Hang: true}), nil))
	h.waitStatus("s", api.SessionStatusRunning)
	file := engine.NewArtifact{Name: "a.txt", SizeBytes: 1, SHA256: strings.Repeat("a", 64)}
	begin := func() (*store.Artifact, error) { return h.e.BeginArtifact(h.ctx, "s", file) }
	first, err := begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := begin(); err != nil {
		t.Fatal(err)
	}
	_, err = begin()
	wantCode(t, err, http.StatusTooManyRequests, api.CodeConcurrencyLimit)

	// Two hours on, the uploads never confirmed have had their time.
	ahead.Store(int64(2 * time.Hour))
	third, err := begin()
	if err != nil {
		t.Fatalf("begin after the pending uploads ran out of time: %v", err)
	}
	_, err = h.e.CompleteArtifact(h.ctx, "s", first.ID)
	wantCode(t, err, http.StatusNotFound, api.CodeNotFound)
	if _, err := h.e.CompleteArtifact(h.ctx, "s", third.ID); err != nil {
		t.Fatal(err)
	}
	fourth, err := begin()
	if err != nil {
		t.Fatal(err)
	}
	_, err = begin()
	wantCode(t, err, http.StatusTooManyRequests, api.CodeConcurrencyLimit)

	if _, err := h.e.Close(h.ctx, "s", true); err != nil {
		t.Fatal(err)
	}
	_, err = h.e.CompleteArtifact(h.ctx, "s", fourth.ID)
	wantCode(t, err, http.StatusConflict, api.CodeSessionClosed)
	// What was confirmed stays confirmed.
	if a, err := h.e.CompleteArtifact(h.ctx, "s", third.ID); err != nil || a.Status != store.ArtifactReady {
		t.Fatalf("confirming again after the close: %v %v", a, err)
	}
}

func TestProfileViewsAndMetadata(t *testing.T) {
	p := api.Profile{}
	p.Capabilities.Custom = map[string]any{"liveViews": []string{"vnc", "terminal_pty", "vnc"}}
	if got := engine.ProfileViews(p); strings.Join(got, ",") != "vnc,terminal_pty" {
		t.Fatalf("typed list: %v", got)
	}
	p.Capabilities.Custom = map[string]any{"liveViews": []any{"terminal_pty", "terminal_pty", 3}}
	if got := engine.ProfileViews(p); strings.Join(got, ",") != "terminal_pty" {
		t.Fatalf("decoded list: %v", got)
	}
	terminal := engine.LiveViewOf(&store.View{ID: "v", Kind: engine.ViewTerminal, Status: store.ViewActive})
	if terminal.Metadata["cols"] != 120 || terminal.Metadata["rows"] != 40 {
		t.Fatalf("terminal metadata: %v", terminal.Metadata)
	}
	if desktop := engine.LiveViewOf(&store.View{ID: "v", Kind: engine.ViewVNC}); desktop.Metadata != nil {
		t.Fatalf("desktop metadata: %v", desktop.Metadata)
	}
}
