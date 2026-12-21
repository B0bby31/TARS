package engine

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/b0bby31/tars/internal/bridge"
	"github.com/b0bby31/tars/internal/ids"
	"github.com/b0bby31/tars/internal/resulttool"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// worker drives one session's agent link: it starts turns from queued
// commands, appends the agent's events, and ends runs. Every write checks
// that this worker still owns the session.
type worker struct {
	e    *Engine
	id   string
	gen  int64
	link Link

	stop     chan struct{}
	stopOnce sync.Once

	// The rest belongs to the run goroutine.

	// runID is the run whose turn is in flight; empty between runs.
	runID string
	// draining is set while the agent is still busy with a turn whose run
	// has already ended. Its output is dropped.
	draining bool
	open     bridge.Open
	buf      []agui.Event
	usage    []agui.TokenUsage
	result   json.RawMessage
	// schema is the profile's outputSchema, compiled; nil when it has none.
	schema     *jsonschema.Schema
	schemaRead bool

	// asks are the questions of the open run that have not ended it yet.
	asks []Ask
	// suspended is set while the turn waits for answers and no run is open.
	// What the agent does meanwhile is held for the resuming run.
	suspended  bool
	heldEvents []agui.Event
	heldAsks   []Ask
	heldEnd    *TurnEnd
	// reported is the usage of this turn that earlier runs accounted for.
	reported []agui.TokenUsage

	flushAt     time.Time // when buffered events are written
	deadline    time.Time // when the run times out
	graceAt     time.Time // when a cancelled run is closed regardless
	drainAt     time.Time // when a draining agent is given up on
	interruptAt time.Time // when the run stops for its questions
}

// maxHeld bounds what is kept of an agent that keeps talking while its turn
// waits for an answer.
const maxHeld = 10000

// answer is one resume entry on its way to the agent.
type answer struct {
	requestID string
	reply     Answer
}

// Attach gives the engine the agent link of a session; this replica now runs
// the session's worker. Any earlier link is fenced off.
func (e *Engine) Attach(ctx context.Context, sessionID string, link Link) error {
	var gen int64
	err := e.update(ctx, sessionID, func(t *txn) error {
		switch {
		case t.s == nil:
			return NotFound("session", sessionID)
		case t.s.Status == api.SessionStatusClosed || t.s.Status == api.SessionStatusError:
			return conflict(api.CodeSessionClosed, "Session %q is %s.", sessionID, t.s.Status)
		}
		t.s.AttachGeneration++
		gen = t.s.AttachGeneration
		t.touch()
		return nil
	})
	if err != nil {
		link.Close()
		return err
	}
	w := &worker{e: e, id: sessionID, gen: gen, link: link, stop: make(chan struct{})}
	e.mu.Lock()
	if e.stopped {
		e.mu.Unlock()
		link.Close()
		return errors.New("engine: stopped")
	}
	old := e.workers[sessionID]
	e.workers[sessionID] = w
	e.wg.Add(1)
	e.mu.Unlock()
	if old != nil {
		old.shutdown()
	}
	go w.run()
	return nil
}

// shutdown makes the worker drop its link and exit, without touching state.
func (w *worker) shutdown() { w.stopOnce.Do(func() { close(w.stop) }) }

func (w *worker) run() {
	defer w.e.wg.Done()
	defer func() {
		w.link.Close()
		w.e.mu.Lock()
		if w.e.workers[w.id] == w {
			delete(w.e.workers, w.id)
		}
		w.e.mu.Unlock()
	}()
	wake, unsubscribe := w.e.store.Subscribe(store.TopicSessionCommands(w.id))
	defer unsubscribe()
	poll := time.NewTicker(w.e.cfg.PollInterval)
	defer poll.Stop()
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()

	alive := w.sync()
	for alive {
		timer.Reset(w.nextTimer())
		select {
		case <-w.stop:
			return
		case sig, ok := <-w.link.Signals():
			if !ok {
				sig = Signal{Err: errors.New("the agent link closed")}
			}
			alive = w.handle(sig)
		case <-wake:
			alive = w.sync()
		case <-poll.C:
			alive = w.sync()
		case <-timer.C:
			alive = w.tick()
		}
	}
}

// nextTimer is how long until the earliest pending deadline.
func (w *worker) nextTimer() time.Duration {
	next := time.Time{}
	for _, at := range []time.Time{w.flushAt, w.deadline, w.graceAt, w.drainAt, w.interruptAt} {
		if !at.IsZero() && (next.IsZero() || at.Before(next)) {
			next = at
		}
	}
	if next.IsZero() {
		return time.Hour
	}
	return max(time.Until(next), 0)
}

// update is Engine.update with the ownership check every worker write needs.
func (w *worker) update(fn func(t *txn) error) error {
	return w.e.update(w.e.ctx, w.id, func(t *txn) error {
		if t.s == nil || t.s.AttachGeneration != w.gen {
			return errFenced
		}
		return fn(t)
	})
}

// failed reports whether err ends the worker, logging what is unexpected.
func (w *worker) failed(err error, doing string) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, errFenced), errors.Is(err, context.Canceled):
		return true
	}
	w.e.log.Error("session worker", "session", w.id, "doing", doing, "error", err)
	return false
}

// sync looks at the session and its commands and acts on them. It returns
// false when the worker should exit.
func (w *worker) sync() bool {
	var start *Turn
	var cancel, resume bool
	var answers []answer
	err := w.update(func(t *txn) error {
		start, cancel, resume, answers = nil, false, false, nil
		cmds, err := t.tx.Commands()
		if err != nil {
			return err
		}
		for _, c := range cmds {
			switch c.Kind {
			case store.CommandCancel:
				if c.RunID == w.runID && w.runID != "" {
					cancel = true
				}
				t.tx.DeleteCommand(c.ID)
			case store.CommandPrompt, store.CommandResume:
				if w.runID != "" || w.draining || start != nil {
					continue // waits for the turn in flight
				}
				run, err := t.tx.Run(c.RunID)
				if err != nil && !errors.Is(err, store.ErrNotFound) {
					return err
				}
				t.tx.DeleteCommand(c.ID)
				if err != nil || run.Status != api.RunStatusQueued || t.s.ActiveRunID != run.ID {
					continue
				}
				if err := t.startRun(run); err != nil {
					return err
				}
				t.setStatus(api.SessionStatusRunning)
				var input agui.RunAgentInput
				if err := json.Unmarshal(run.Input, &input); err != nil {
					return err
				}
				if !w.schemaRead {
					// The snapshot never changes, so it is read once.
					if w.schema, err = outputSchema(t.s.ProfileSnapshot); err != nil {
						return err
					}
					w.schemaRead = true
				}
				start = &Turn{RunID: run.ID, Messages: input.Messages, Input: input}
				w.deadline = *run.DeadlineAt
				if c.Kind == store.CommandResume {
					resume = true
					if answers, err = t.answers(run.ID, input.Resume); err != nil {
						return err
					}
				}
			}
		}
		if start == nil && t.s.Status == api.SessionStatusStarting && t.s.ActiveRunID == "" {
			// Ready, with nothing to run: its first run was cancelled.
			t.setStatus(api.SessionStatusIdle)
		}
		return nil
	})
	if err != nil {
		return !w.failed(err, "sync")
	}
	switch {
	case start != nil && resume:
		if !w.begin(start.RunID, answers) {
			return false
		}
	case start != nil:
		w.runID, w.open, w.buf, w.usage, w.result, w.reported = start.RunID, bridge.Open{}, nil, nil, nil, nil
		w.graceAt, w.flushAt = time.Time{}, time.Time{}
		if err := w.link.StartTurn(w.e.ctx, *start); err != nil {
			return w.end(failed(RunErrorAgent, "The agent did not accept the prompt: "+err.Error()), false)
		}
	}
	if cancel && w.graceAt.IsZero() {
		w.stopTurn()
	}
	return true
}

// stopTurn asks the agent to stop its turn. Questions it has open are
// answered as abandoned, which is what the agent is owed on a cancel.
func (w *worker) stopTurn() {
	w.graceAt = time.Now().Add(w.e.cfg.CancelGrace)
	if err := w.link.Cancel(w.e.ctx); err != nil {
		w.e.log.Warn("cancel not delivered", "session", w.id, "error", err)
	}
	for _, ask := range w.asks {
		w.reply(ask.RequestID, Answer{Cancelled: true})
	}
	w.asks, w.interruptAt = nil, time.Time{}
}

func (w *worker) reply(requestID string, a Answer) {
	if err := w.link.Answer(w.e.ctx, requestID, a); err != nil {
		w.e.log.Warn("answer not delivered", "session", w.id, "error", err)
	}
}

// begin opens a resuming run: it continues the turn that has been waiting,
// with what the agent did meanwhile and the answers to its questions.
func (w *worker) begin(runID string, answers []answer) bool {
	if !w.suspended {
		// The questions were asked of an agent this worker no longer has.
		w.runID, w.open, w.buf = runID, bridge.Open{}, nil
		return w.end(failed(RunErrorAgent, "The agent is no longer waiting for these answers."), false)
	}
	held := Signal{Events: w.heldEvents, End: w.heldEnd}
	asks := w.heldAsks
	w.suspended, w.heldEvents, w.heldAsks, w.heldEnd = false, nil, nil, nil
	w.runID, w.open, w.buf = runID, bridge.Open{}, nil
	w.graceAt, w.flushAt = time.Time{}, time.Time{}
	if held.End == nil {
		abandoned := false
		for _, a := range answers {
			abandoned = abandoned || a.reply.Cancelled
		}
		if abandoned {
			// Abandoning one question abandons the turn: ACP has no way to
			// decline an answer and go on.
			for i := range answers {
				answers[i].reply = Answer{Cancelled: true}
			}
			w.asks = asks
			w.stopTurn()
			asks = nil
		}
		for _, a := range answers {
			w.reply(a.requestID, a.reply)
		}
		// Questions asked while the turn waited stop this run in turn.
		if len(asks) > 0 {
			w.asks, w.interruptAt = asks, time.Now().Add(w.e.cfg.FlushInterval)
		}
	}
	if len(held.Events) > 0 || held.End != nil {
		return w.handle(held)
	}
	return true
}

// handle acts on one signal from the agent.
func (w *worker) handle(sig Signal) bool {
	if sig.Err != nil {
		err := w.update(func(t *txn) error {
			if err := w.write(t); err != nil {
				return err
			}
			return t.failSession(RunErrorAgentLost, "The agent was lost: "+sig.Err.Error())
		})
		w.failed(err, "agent lost")
		return false
	}
	if w.runID == "" && w.suspended {
		// The turn waits for answers: what it does is kept for the run
		// that brings them.
		if room := maxHeld - len(w.heldEvents); room >= len(sig.Events) {
			w.heldEvents = append(w.heldEvents, sig.Events...)
		} else {
			w.e.log.Warn("agent events dropped while awaiting an interrupt", "session", w.id, "events", len(sig.Events))
		}
		if sig.Usage != nil {
			w.usage = sig.Usage
		}
		if sig.Result != nil && w.checkResult(sig.Result) == nil {
			w.result = sig.Result
		}
		if sig.Ask != nil {
			w.heldAsks = append(w.heldAsks, *sig.Ask)
		}
		if sig.End != nil {
			w.heldEnd = sig.End
		}
		return true
	}
	if w.runID == "" {
		// Output of a turn whose run has ended is dropped; a question gets
		// the only answer left.
		if sig.Ask != nil {
			w.reply(sig.Ask.RequestID, Answer{Cancelled: true})
		}
		if sig.End != nil && w.draining {
			w.draining, w.drainAt = false, time.Time{}
			return w.sync()
		}
		return true
	}
	for i := range sig.Events {
		ev := sig.Events[i]
		if err := w.open.Admit(&ev); err != nil {
			w.e.log.Warn("agent event dropped", "session", w.id, "run", w.runID, "error", err)
			continue
		}
		w.buf = append(w.buf, ev)
	}
	if sig.Usage != nil {
		w.usage = sig.Usage
	}
	if sig.Result != nil {
		// The result tool has validated it; this is the check that counts.
		if err := w.checkResult(sig.Result); err != nil {
			w.e.log.Warn("structured result refused", "session", w.id, "run", w.runID, "error", err)
		} else {
			w.result = sig.Result
		}
	}
	if sig.Ask != nil {
		switch {
		case !w.e.Capabilities().Interrupts:
			w.reply(sig.Ask.RequestID, Answer{Refused: true})
		case !w.graceAt.IsZero():
			w.reply(sig.Ask.RequestID, Answer{Cancelled: true}) // the run is being cancelled
		default:
			// Questions asked together stop the run together.
			w.asks = append(w.asks, *sig.Ask)
			if w.interruptAt.IsZero() {
				w.interruptAt = time.Now().Add(w.e.cfg.FlushInterval)
			}
		}
	}
	if sig.End != nil {
		switch {
		case sig.End.Err != nil:
			code := sig.End.Err.Code
			if code == "" {
				code = RunErrorAgent
			}
			return w.end(failed(code, sig.End.Err.Message), false)
		case sig.End.Cancelled:
			return w.end(cancelled(), false)
		}
		if w.schema != nil && w.result == nil {
			return w.end(failed(RunErrorAgent, "The agent ended its turn without handing in the structured result its profile requires."), false)
		}
		return w.end(ending{status: api.RunStatusSucceeded, outcome: "success", result: w.result}, false)
	}
	if len(w.buf) > 0 && w.flushAt.IsZero() {
		w.flushAt = time.Now().Add(w.e.cfg.FlushInterval)
	}
	return true
}

// write appends the buffered events inside a transaction.
func (w *worker) write(t *txn) error {
	if w.runID == "" || len(w.buf) == 0 {
		return nil
	}
	if t.s.ActiveRunID != w.runID {
		return errFenced
	}
	red, err := t.reducer()
	if err != nil {
		return err
	}
	for i := range w.buf {
		ev := w.buf[i]
		ev.Timestamp = msOf(t.now)
		seq := t.emit(w.runID, ev.Type, ev)
		if err := red.Apply(seq, w.runID, &ev); err != nil {
			return err
		}
	}
	state, err := json.Marshal(w.open)
	if err != nil {
		return err
	}
	t.s.TranslatorState, t.s.LastActivityAt = state, &t.now
	t.touch()
	return nil
}

// flush writes the buffered events.
func (w *worker) flush() bool {
	err := w.update(w.write)
	if err != nil {
		return !w.failed(err, "flush")
	}
	w.buf, w.flushAt = nil, time.Time{}
	return true
}

// end writes what is buffered and the run's terminal event as one change.
// stillBusy says the agent has not ended its turn, so the worker drains it.
func (w *worker) end(how ending, stillBusy bool) bool {
	how.usage = usageSince(w.usage, w.reported)
	closed := false
	err := w.update(func(t *txn) error {
		if err := w.write(t); err != nil {
			return err
		}
		run, err := t.activeRun()
		if err != nil {
			return err
		}
		if run == nil || run.ID != w.runID {
			return errFenced
		}
		if err := t.endRun(run, how); err != nil {
			return err
		}
		if err := t.settle(); err != nil {
			return err
		}
		closed = t.s.Status == api.SessionStatusClosed
		return nil
	})
	if err != nil {
		// Whatever went wrong, the worker cannot keep a run it failed to end.
		w.failed(err, "end run")
		return false
	}
	w.runID, w.buf, w.open = "", nil, bridge.Open{}
	w.flushAt, w.deadline, w.graceAt = time.Time{}, time.Time{}, time.Time{}
	w.reported = w.usage
	if closed {
		return false
	}
	if stillBusy {
		// The turn is over as far as clients go; its questions with it.
		for _, ask := range w.asks {
			w.reply(ask.RequestID, Answer{Cancelled: true})
		}
	}
	w.asks, w.interruptAt = nil, time.Time{}
	if stillBusy {
		w.draining, w.drainAt = true, time.Now().Add(w.e.cfg.StopTimeout)
		return true
	}
	return w.sync()
}

// tick acts on whichever deadline has passed.
func (w *worker) tick() bool {
	now := time.Now()
	due := func(at time.Time) bool { return !at.IsZero() && !at.After(now) }
	switch {
	case w.runID != "" && due(w.deadline):
		if err := w.link.Cancel(w.e.ctx); err != nil {
			w.e.log.Warn("cancel not delivered", "session", w.id, "error", err)
		}
		return w.end(failed(api.RunErrorTimeout, "The run exceeded its time limit."), true)
	case w.runID != "" && due(w.graceAt):
		return w.end(cancelled(), true)
	case w.runID != "" && due(w.interruptAt):
		return w.interrupt()
	case w.draining && due(w.drainAt):
		err := w.update(func(t *txn) error {
			return t.failSession(RunErrorAgent, "The agent did not stop when asked to.")
		})
		w.failed(err, "give up on agent")
		return false
	case due(w.flushAt):
		return w.flush()
	}
	return true
}

// interrupt ends the run because its turn waits for answers. The turn stays
// in flight; the session awaits a resuming run.
func (w *worker) interrupt() bool {
	asks := w.asks
	interruptIDs := make([]string, len(asks))
	for i := range asks {
		interruptIDs[i] = ids.New("int")
	}
	err := w.update(func(t *txn) error {
		if err := w.write(t); err != nil {
			return err
		}
		run, err := t.activeRun()
		if err != nil {
			return err
		}
		if run == nil || run.ID != w.runID {
			return errFenced
		}
		var expires *time.Time
		if ttl := w.e.cfg.InterruptTTL; ttl > 0 {
			at := t.now.Add(ttl)
			expires = &at
		}
		list := make([]agui.Interrupt, len(asks))
		for i, ask := range asks {
			list[i] = ask.Interrupt
			list[i].ID = interruptIDs[i]
			if expires != nil {
				list[i].ExpiresAt = rfc3339(*expires)
			}
		}
		end := ending{status: api.RunStatusInterrupted, outcome: "interrupt", interrupts: list, usage: usageSince(w.usage, w.reported)}
		if err := t.endRun(run, end); err != nil {
			return err
		}
		for i := range list {
			t.openInterrupt(&store.Interrupt{
				ID: list[i].ID, SessionID: t.s.ID, RunID: run.ID, Interrupt: list[i], AgentRequestID: asks[i].RequestID,
				Status: store.InterruptPending, CreatedAt: t.now, ExpiresAt: expires,
			})
		}
		t.setStatus(api.SessionStatusAwaitingInterrupt)
		return nil
	})
	if err != nil {
		w.failed(err, "interrupt run")
		return false
	}
	w.runID, w.buf, w.open = "", nil, bridge.Open{}
	w.flushAt, w.deadline, w.graceAt, w.interruptAt = time.Time{}, time.Time{}, time.Time{}, time.Time{}
	w.reported, w.asks, w.suspended = w.usage, nil, true
	return true
}

// usageSince is what a turn has used beyond what earlier runs reported.
func usageSince(total, reported []agui.TokenUsage) []agui.TokenUsage {
	if len(reported) == 0 || len(total) == 0 {
		return total
	}
	less := func(a, b *int64) *int64 {
		if a == nil || b == nil {
			return a
		}
		return agui.Ptr(max(*a-*b, 0))
	}
	out := make([]agui.TokenUsage, 0, len(total))
	for _, u := range total {
		for _, r := range reported {
			if r.Provider == u.Provider && r.Model == u.Model {
				u.InputTokens, u.OutputTokens = less(u.InputTokens, r.InputTokens), less(u.OutputTokens, r.OutputTokens)
				u.TotalTokens, u.ReasoningTokens = less(u.TotalTokens, r.TotalTokens), less(u.ReasoningTokens, r.ReasoningTokens)
				u.CachedInputTokens = less(u.CachedInputTokens, r.CachedInputTokens)
				u.CacheWriteInputTokens = less(u.CacheWriteInputTokens, r.CacheWriteInputTokens)
			}
		}
		out = append(out, u)
	}
	return out
}

// outputSchema compiles the outputSchema of a session's profile snapshot.
func outputSchema(snapshot json.RawMessage) (*jsonschema.Schema, error) {
	var profile struct {
		OutputSchema json.RawMessage `json:"outputSchema"`
	}
	if len(snapshot) == 0 {
		return nil, nil
	}
	if err := json.Unmarshal(snapshot, &profile); err != nil {
		return nil, err
	}
	if len(profile.OutputSchema) == 0 || string(profile.OutputSchema) == "null" {
		return nil, nil
	}
	return resulttool.Compile(profile.OutputSchema)
}

func (w *worker) checkResult(result json.RawMessage) error {
	if !json.Valid(result) {
		return errors.New("the result is not JSON")
	}
	if w.schema == nil {
		return nil
	}
	return resulttool.Validate(w.schema, result)
}
