package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

type harness struct {
	t   *testing.T
	e   *engine.Engine
	st  store.Store
	rt  *inprocess.Runtime
	ctx context.Context
}

func profiles() engine.StaticProfiles {
	return engine.StaticProfiles{{
		Name: "default", Runnable: true,
		Limits: api.ProfileLimits{DefaultRunTimeoutSeconds: 60, MaxRunTimeoutSeconds: 600, DefaultIdleTTLSeconds: 60, MaxIdleTTLSeconds: 600, MaxLifetimeSeconds: 3600},
	}}
}

func newHarness(t *testing.T, mutate func(*engine.Config, *inprocess.Runtime)) *harness {
	t.Helper()
	cfg := engine.Config{
		CancelGrace: 150 * time.Millisecond, StopTimeout: 400 * time.Millisecond, StartupTimeout: time.Second,
		ReapInterval: 20 * time.Millisecond, PollInterval: 100 * time.Millisecond, FlushInterval: 2 * time.Millisecond,
	}
	rt := &inprocess.Runtime{}
	if mutate != nil {
		mutate(&cfg, rt)
	}
	st := memory.New()
	e := engine.New(st, profiles(), rt, cfg)
	rt.Attach = e.Attach
	e.Start()
	t.Cleanup(e.Stop)
	return &harness{t: t, e: e, st: st, rt: rt, ctx: context.Background()}
}

func prompt(steps ...fakeharness.Step) string {
	return fakeharness.Script{Steps: steps}.Prompt("")
}

// body builds a RunAgentInput with one new user message after history.
func body(thread, run, text string, lifecycle map[string]any, history ...agui.Message) []byte {
	messages := []any{}
	for _, m := range history {
		messages = append(messages, m)
	}
	messages = append(messages, map[string]any{"id": "u-" + run, "role": "user", "content": text})
	in := map[string]any{"threadId": thread, "runId": run, "messages": messages}
	if lifecycle != nil {
		in["forwardedProps"] = map[string]any{"session": map[string]any{"lifecycle": lifecycle}}
	}
	raw, _ := json.Marshal(in)
	return raw
}

func (h *harness) submit(raw []byte) (*engine.Submission, error) {
	req, err := engine.ParseRequest(raw)
	if err != nil {
		return nil, err
	}
	return h.e.Submit(h.ctx, "", "", req)
}

func (h *harness) mustSubmit(raw []byte) *engine.Submission {
	h.t.Helper()
	sub, err := h.submit(raw)
	if err != nil {
		h.t.Fatalf("submit: %v", err)
	}
	return sub
}

func (h *harness) eventually(what string, ok func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			h.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (h *harness) session(id string) *store.Session {
	h.t.Helper()
	s, err := h.st.GetSession(h.ctx, id)
	if err != nil {
		h.t.Fatalf("get session: %v", err)
	}
	return s
}

func (h *harness) run(session, id string) *store.Run {
	h.t.Helper()
	r, err := h.st.GetRun(h.ctx, session, id)
	if err != nil {
		h.t.Fatalf("get run: %v", err)
	}
	return r
}

func (h *harness) waitStatus(id string, want api.SessionStatus) *store.Session {
	h.t.Helper()
	h.eventually(fmt.Sprintf("session %s to be %s", id, want), func() bool { return h.session(id).Status == want })
	return h.session(id)
}

func (h *harness) waitRun(session, id string, want api.RunStatus) *store.Run {
	h.t.Helper()
	h.eventually(fmt.Sprintf("run %s to be %s", id, want), func() bool { return h.run(session, id).Status == want })
	return h.run(session, id)
}

// events returns the types of a session's events, checking that sequence
// numbers are contiguous from 1.
func (h *harness) events(session string) []string {
	h.t.Helper()
	events, err := h.st.ReadEvents(h.ctx, session, 0, 0)
	if err != nil {
		h.t.Fatal(err)
	}
	var out []string
	for i, ev := range events {
		if ev.Seq != int64(i+1) {
			h.t.Fatalf("event %d has seq %d", i, ev.Seq)
		}
		out = append(out, string(ev.Type))
	}
	return out
}

func (h *harness) messages(session string) []agui.Message {
	h.t.Helper()
	snapshot, err := h.e.Messages(h.ctx, session)
	if err != nil {
		h.t.Fatal(err)
	}
	return snapshot.Messages
}

func wantCode(t *testing.T, err error, status int, code string) {
	t.Helper()
	var e *engine.Error
	if !errors.As(err, &e) || e.Status != status || e.Code != code {
		t.Fatalf("got error %v, want %d %s", err, status, code)
	}
}

func equal(t *testing.T, got []string, want ...string) {
	t.Helper()
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("got  %v\nwant %v", got, want)
	}
}

func TestQueuedRunCancelledIsACompleteRun(t *testing.T) {
	// One slot, held by another session, keeps ours queued.
	h := newHarness(t, func(c *engine.Config, _ *inprocess.Runtime) { c.MaxActiveSessions = 1 })
	h.mustSubmit(body("holder", "r1", prompt(fakeharness.Step{Hang: true}), nil))
	h.waitStatus("holder", api.SessionStatusRunning)
	sub := h.mustSubmit(body("waiting", "r1", "hello", nil))
	if sub.Session.Status != api.SessionStatusQueued || sub.Run.Status != api.RunStatusQueued {
		t.Fatalf("session %s run %s, want both queued", sub.Session.Status, sub.Run.Status)
	}
	time.Sleep(150 * time.Millisecond)
	if got := h.session("waiting").Status; got != api.SessionStatusQueued {
		t.Fatalf("session is %s while the only slot is taken", got)
	}

	s, r, err := h.e.Cancel(h.ctx, "waiting", "")
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != api.RunStatusCancelled || r.StartSeq != 1 || s.Status != api.SessionStatusQueued || s.ActiveRunID != "" {
		t.Fatalf("after cancel: run %s startSeq %d, session %s active %q", r.Status, r.StartSeq, s.Status, s.ActiveRunID)
	}
	equal(t, h.events("waiting"), "RUN_STARTED", "RUN_FINISHED")
	if len(h.messages("waiting")) != 1 {
		t.Fatal("the cancelled run's message is not part of the conversation its RUN_STARTED announced")
	}
	_, _, err = h.e.Cancel(h.ctx, "waiting", "")
	wantCode(t, err, http.StatusConflict, api.CodeRunNotActive)

	// The session keeps its place, becomes idle once it has a sandbox, and
	// takes another run.
	if _, err := h.e.Close(h.ctx, "holder", true); err != nil {
		t.Fatal(err)
	}
	h.waitStatus("waiting", api.SessionStatusIdle)
	h.mustSubmit(body("waiting", "r2", "again", nil, h.messages("waiting")...))
	h.waitRun("waiting", "r2", api.RunStatusSucceeded)
}

func TestQueuedRunCancelledOneShotCloses(t *testing.T) {
	h := newHarness(t, func(c *engine.Config, _ *inprocess.Runtime) { c.MaxActiveSessions = 1 })
	h.mustSubmit(body("holder", "r1", prompt(fakeharness.Step{Hang: true}), nil))
	h.waitStatus("holder", api.SessionStatusRunning)
	h.mustSubmit(body("oneshot", "r1", "hello", map[string]any{"idleTtlSeconds": 0}))
	s, _, err := h.e.Cancel(h.ctx, "oneshot", "r1")
	if err != nil {
		t.Fatal(err)
	}
	if s.Status != api.SessionStatusClosed || s.ClosedAt == nil {
		t.Fatalf("session is %s, want closed", s.Status)
	}
	equal(t, h.events("oneshot"), "RUN_STARTED", "RUN_FINISHED")
}

func TestQueuedRunExpiresWithOneTerminalEvent(t *testing.T) {
	h := newHarness(t, func(c *engine.Config, _ *inprocess.Runtime) { c.MaxActiveSessions = 1 })
	h.mustSubmit(body("holder", "r1", prompt(fakeharness.Step{Hang: true}), nil))
	h.waitStatus("holder", api.SessionStatusRunning)
	h.mustSubmit(body("late", "r1", "hello", map[string]any{"maxLifetimeSeconds": 1}))
	s := h.waitStatus("late", api.SessionStatusClosed)
	if s.ClosedAt == nil {
		t.Fatal("closedAt is not set")
	}
	equal(t, h.events("late"), "RUN_ERROR")
	r := h.run("late", "r1")
	if r.Status != api.RunStatusFailed || r.Error == nil || r.Error.Code != api.RunErrorSessionExpired || r.StartSeq != 1 {
		t.Fatalf("run is %s, error %+v, startSeq %d", r.Status, r.Error, r.StartSeq)
	}
	if len(h.messages("late")) != 0 {
		t.Fatal("a run that never started left messages behind")
	}
}

func TestQueuedSessionClosed(t *testing.T) {
	h := newHarness(t, func(c *engine.Config, _ *inprocess.Runtime) { c.MaxActiveSessions = 1 })
	h.mustSubmit(body("holder", "r1", prompt(fakeharness.Step{Hang: true}), nil))
	h.waitStatus("holder", api.SessionStatusRunning)
	h.mustSubmit(body("waiting", "r1", "hello", nil))
	s, err := h.e.Close(h.ctx, "waiting", true)
	if err != nil || s.Status != api.SessionStatusClosed {
		t.Fatalf("close: %v, session %v", err, s)
	}
	equal(t, h.events("waiting"), "RUN_STARTED", "RUN_FINISHED")
	if r := h.run("waiting", "r1"); r.Status != api.RunStatusCancelled {
		t.Fatalf("run is %s", r.Status)
	}
	// The slot it never took goes to nobody; the holder is untouched.
	if got := h.session("holder").Status; got != api.SessionStatusRunning {
		t.Fatalf("holder is %s", got)
	}
}

func TestAdmissionIsOldestFirstAndCapped(t *testing.T) {
	h := newHarness(t, func(c *engine.Config, _ *inprocess.Runtime) { c.MaxActiveSessions, c.MaxQueuedSessions = 1, 2 })
	h.mustSubmit(body("a", "r1", prompt(fakeharness.Step{Hang: true}), nil))
	h.waitStatus("a", api.SessionStatusRunning)
	h.mustSubmit(body("b", "r1", "hello", nil))
	time.Sleep(5 * time.Millisecond)
	h.mustSubmit(body("c", "r1", "hello", nil))
	_, err := h.submit(body("d", "r1", "hello", nil))
	wantCode(t, err, http.StatusTooManyRequests, api.CodeConcurrencyLimit)

	if _, err := h.e.Close(h.ctx, "a", true); err != nil {
		t.Fatal(err)
	}
	h.waitRun("b", "r1", api.RunStatusSucceeded)
	if got := h.session("c").Status; got != api.SessionStatusQueued {
		t.Fatalf("c is %s while b holds the slot", got)
	}
	if _, err := h.e.Close(h.ctx, "b", true); err != nil {
		t.Fatal(err)
	}
	h.waitRun("c", "r1", api.RunStatusSucceeded)
}

func TestStartupFailure(t *testing.T) {
	h := newHarness(t, func(_ *engine.Config, rt *inprocess.Runtime) {
		rt.FailStart = func(string) error { return errors.New("no sandbox available") }
	})
	h.mustSubmit(body("s", "r1", "hello", nil))
	s := h.waitStatus("s", api.SessionStatusError)
	if !strings.Contains(s.ErrorMessage, "no sandbox available") {
		t.Fatalf("errorMessage is %q", s.ErrorMessage)
	}
	equal(t, h.events("s"), "RUN_ERROR")
	if r := h.run("s", "r1"); r.Status != api.RunStatusFailed || r.Error.Code != engine.RunErrorStartupFailed {
		t.Fatalf("run is %s with %+v", r.Status, r.Error)
	}
	_, err := h.submit(body("s", "r2", "again", nil))
	wantCode(t, err, http.StatusConflict, api.CodeSessionClosed)
	_, _, err = h.e.Cancel(h.ctx, "s", "")
	wantCode(t, err, http.StatusConflict, api.CodeSessionClosed)
	// A session in error can still be closed.
	if s, err := h.e.Close(h.ctx, "s", true); err != nil || s.Status != api.SessionStatusClosed {
		t.Fatalf("close: %v %v", err, s)
	}
}

func TestStartupTimeout(t *testing.T) {
	h := newHarness(t, func(c *engine.Config, rt *inprocess.Runtime) {
		c.StartupTimeout = 100 * time.Millisecond
		rt.StartDelay = time.Hour
	})
	h.mustSubmit(body("s", "r1", "hello", nil))
	h.waitStatus("s", api.SessionStatusError)
	equal(t, h.events("s"), "RUN_ERROR")
}

// TestOnlyTheLeaderReaps: a replica that does not lead leaves the clocks
// to the one that does.
func TestOnlyTheLeaderReaps(t *testing.T) {
	var leading atomic.Bool
	h := newHarness(t, func(c *engine.Config, rt *inprocess.Runtime) {
		c.StartupTimeout = 100 * time.Millisecond
		c.Leader = leading.Load
		rt.StartDelay = time.Hour
	})
	h.mustSubmit(body("s", "r1", "hello", nil))
	time.Sleep(600 * time.Millisecond)
	if got := h.session("s").Status; got != api.SessionStatusStarting {
		t.Fatalf("a replica that does not lead moved the session to %s", got)
	}
	leading.Store(true)
	h.waitStatus("s", api.SessionStatusError)
}

func TestCancelClosesWhatIsOpen(t *testing.T) {
	h := newHarness(t, nil)
	h.mustSubmit(body("s", "r1", prompt(
		fakeharness.Step{Think: "thinking"},
		fakeharness.Step{Tool: &fakeharness.ToolStep{ID: "t1", Title: "tool", Open: true}},
		fakeharness.Step{Say: "partial"},
		fakeharness.Step{Hang: true},
	), nil))
	h.eventually("the message to be stored", func() bool { return len(h.messages("s")) == 0 && len(h.events("s")) >= 8 })
	if _, _, err := h.e.Cancel(h.ctx, "s", "r1"); err != nil {
		t.Fatal(err)
	}
	// Cancelling twice is harmless.
	if _, _, err := h.e.Cancel(h.ctx, "s", "r1"); err != nil {
		t.Fatal(err)
	}
	h.waitRun("s", "r1", api.RunStatusCancelled)
	equal(t, h.events("s"),
		"RUN_STARTED", "REASONING_START", "REASONING_MESSAGE_START", "REASONING_MESSAGE_CONTENT", "REASONING_MESSAGE_END", "REASONING_END",
		"TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END",
		// The call never got its input: it is told whole when the turn ends.
		"TOOL_CALL_START", "TOOL_CALL_ARGS", "TOOL_CALL_END", "RUN_FINISHED")
	h.waitStatus("s", api.SessionStatusIdle)
	var roles []string
	for _, m := range h.messages("s") {
		roles = append(roles, m.Role)
	}
	equal(t, roles, "user", "reasoning", "assistant", "assistant")
}

func TestAgentIgnoringCancelIsClosedAfterGrace(t *testing.T) {
	h := newHarness(t, nil)
	h.mustSubmit(body("s", "r1", prompt(
		fakeharness.Step{IgnoreCancel: true},
		fakeharness.Step{Say: "busy"},
		fakeharness.Step{SleepMs: 300},
		fakeharness.Step{Say: " late output"},
	), nil))
	h.waitRun("s", "r1", api.RunStatusRunning)
	h.eventually("output", func() bool { return len(h.events("s")) >= 3 })
	asked := time.Now()
	if _, _, err := h.e.Cancel(h.ctx, "s", ""); err != nil {
		t.Fatal(err)
	}
	h.waitRun("s", "r1", api.RunStatusCancelled)
	if waited := time.Since(asked); waited < 140*time.Millisecond {
		t.Fatalf("the run was closed after %s, before the grace period", waited)
	}
	want := []string{"RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "RUN_FINISHED"}
	equal(t, h.events("s"), want...)

	// The next run waits for the agent to finish its old turn; that turn's
	// late output is dropped.
	h.mustSubmit(body("s", "r2", "next", nil, h.messages("s")...))
	h.waitRun("s", "r2", api.RunStatusSucceeded)
	events := h.events("s")
	equal(t, events[:len(want)], want...)
	if got := events[len(want)]; got != "RUN_STARTED" {
		t.Fatalf("after the cancelled run comes %s", got)
	}
	for _, m := range h.messages("s") {
		if text, _ := agui.TextOf(m.Content); strings.Contains(text, "late output") {
			t.Fatal("output of the cancelled turn reached the conversation")
		}
	}
}

func TestAgentThatNeverStopsFailsTheSession(t *testing.T) {
	h := newHarness(t, nil)
	h.mustSubmit(body("s", "r1", prompt(fakeharness.Step{IgnoreCancel: true}, fakeharness.Step{Hang: true}), nil))
	h.waitRun("s", "r1", api.RunStatusRunning)
	if _, _, err := h.e.Cancel(h.ctx, "s", ""); err != nil {
		t.Fatal(err)
	}
	h.waitRun("s", "r1", api.RunStatusCancelled)
	s := h.waitStatus("s", api.SessionStatusError)
	if s.ErrorMessage == "" {
		t.Fatal("no errorMessage")
	}
	equal(t, h.events("s"), "RUN_STARTED", "RUN_FINISHED")
}

func TestAgentCrashFailsRunAndSession(t *testing.T) {
	h := newHarness(t, nil)
	h.mustSubmit(body("s", "r1", prompt(fakeharness.Step{Say: "half a"}, fakeharness.Step{Crash: true}), nil))
	h.waitStatus("s", api.SessionStatusError)
	equal(t, h.events("s"), "RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "RUN_ERROR")
	if r := h.run("s", "r1"); r.Status != api.RunStatusFailed || r.Error.Code != engine.RunErrorAgentLost {
		t.Fatalf("run is %s with %+v", r.Status, r.Error)
	}
}

func TestUsageAndResult(t *testing.T) {
	tokens := func(in, out int64) []agui.TokenUsage {
		return []agui.TokenUsage{{Model: "m", InputTokens: &in, OutputTokens: &out, TotalTokens: agui.Ptr(in + out)}}
	}
	h := newStubHarness(t, func(engine.Turn) []engine.Signal {
		return []engine.Signal{
			{Events: say("m", "ok")},
			{Usage: tokens(1, 1)},
			{Usage: tokens(10, 5)}, // replaces the earlier report
			{Result: json.RawMessage(`{"passed":true}`)},
			{End: &engine.TurnEnd{}},
		}
	})
	for i, run := range []string{"r1", "r2"} {
		var history []agui.Message
		if i > 0 {
			history = h.messages("s")
		}
		h.mustSubmit(body("s", run, "go", nil, history...))
		r := h.waitRun("s", run, api.RunStatusSucceeded)
		if string(r.Result) != `{"passed":true}` || len(r.Usage) != 1 || *r.Usage[0].TotalTokens != 15 {
			t.Fatalf("run result %s usage %+v", r.Result, r.Usage)
		}
		h.waitStatus("s", api.SessionStatusIdle)
	}
	if u := h.session("s").Usage; len(u) != 1 || *u[0].InputTokens != 20 || *u[0].TotalTokens != 30 {
		t.Fatalf("session usage %+v", u)
	}
}

func TestSecondRunOnStartingSession(t *testing.T) {
	h := newHarness(t, func(_ *engine.Config, rt *inprocess.Runtime) { rt.StartDelay = 200 * time.Millisecond })
	h.mustSubmit(body("s", "r1", "one", nil))
	h.waitStatus("s", api.SessionStatusStarting)
	_, err := h.submit(body("s", "r2", "two", nil))
	wantCode(t, err, http.StatusConflict, api.CodeRunAlreadyActive)
	if _, _, err := h.e.Cancel(h.ctx, "s", "r1"); err != nil {
		t.Fatal(err)
	}
	// A run accepted while the session is still starting runs once it is up.
	h.mustSubmit(body("s", "r2", "two", nil, h.messages("s")...))
	h.waitRun("s", "r2", api.RunStatusSucceeded)
	equal(t, h.events("s")[:3], "RUN_STARTED", "RUN_FINISHED", "RUN_STARTED")
}

func TestInvalidAgentEventsAreDropped(t *testing.T) {
	// Content for a message that was never started, a second start of an
	// open tool call, and an event only the backend may write are refused
	// rather than stored: one bad event breaks every later replay.
	h := newStubHarness(t, func(turn engine.Turn) []engine.Signal {
		return []engine.Signal{
			{Events: []agui.Event{
				{Type: agui.EventTypeTextMessageContent, MessageID: "ghost", Delta: agui.Text("lost")},
				{Type: agui.EventTypeToolCallStart, ToolCallID: "dup", ToolCallName: "one"},
				{Type: agui.EventTypeToolCallStart, ToolCallID: "dup", ToolCallName: "two"},
				{Type: agui.EventTypeRunFinished, ThreadID: "s", RunID: turn.RunID},
			}},
			{Events: say("m-"+turn.RunID, "fine")},
			{End: &engine.TurnEnd{}},
		}
	})
	h.mustSubmit(body("s", "r1", "go", nil))
	h.waitRun("s", "r1", api.RunStatusSucceeded)
	equal(t, h.events("s"), "RUN_STARTED", "TOOL_CALL_START", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "TOOL_CALL_END", "RUN_FINISHED")
}

// say is a complete assistant text message.
func say(id, text string) []agui.Event {
	return []agui.Event{
		{Type: agui.EventTypeTextMessageStart, MessageID: id, Role: "assistant"},
		{Type: agui.EventTypeTextMessageContent, MessageID: id, Delta: agui.Text(text)},
		{Type: agui.EventTypeTextMessageEnd, MessageID: id},
	}
}

// stubRuntime attaches agents that answer every turn with fixed signals.
type stubRuntime struct {
	attach func(ctx context.Context, sessionID string, link engine.Link) error
	play   func(engine.Turn) []engine.Signal
}

func (r *stubRuntime) Provision(ctx context.Context, s *store.Session) error {
	return r.attach(ctx, s.ID, &stubLink{play: r.play, signals: make(chan engine.Signal, 64), closed: make(chan struct{})})
}

func (r *stubRuntime) Release(context.Context, string) error { return nil }

type stubLink struct {
	play    func(engine.Turn) []engine.Signal
	signals chan engine.Signal
	closed  chan struct{}
	once    sync.Once
}

func (l *stubLink) StartTurn(_ context.Context, turn engine.Turn) error {
	for _, sig := range l.play(turn) {
		l.signals <- sig
	}
	return nil
}
func (l *stubLink) Cancel(context.Context) error { return nil }
func (l *stubLink) Answer(context.Context, string, engine.Answer) error {
	return nil
}
func (l *stubLink) Checkpoint() engine.Checkpoint { return engine.Checkpoint{} }
func (l *stubLink) Ack(int64)                     {}
func (l *stubLink) Detach()                       { l.Close() }
func (l *stubLink) Signals() <-chan engine.Signal { return l.signals }
func (l *stubLink) Close()                        { l.once.Do(func() { close(l.closed) }) }

// newStubHarness is newHarness with stub agents in place of fake harnesses.
func newStubHarness(t *testing.T, play func(engine.Turn) []engine.Signal) *harness {
	t.Helper()
	cfg := engine.Config{ReapInterval: 20 * time.Millisecond, PollInterval: 100 * time.Millisecond, FlushInterval: 2 * time.Millisecond}
	rt := &stubRuntime{play: play}
	st := memory.New()
	e := engine.New(st, profiles(), rt, cfg)
	rt.attach = e.Attach
	e.Start()
	t.Cleanup(e.Stop)
	return &harness{t: t, e: e, st: st, ctx: context.Background()}
}
