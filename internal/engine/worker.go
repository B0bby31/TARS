package engine

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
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

	// seq is the agent message the worker's state reflects, and linkState
	// the link's state then; acked is how far the link has been told.
	seq       int64
	acked     int64
	linkState json.RawMessage
	// written is set once a transaction has the buffered events in it.
	written bool
	// next, when set, is the state the transaction in progress leaves the
	// worker in, where that differs from the state it starts from.
	next *carry
	// over is set when the session has ended for this agent: its link is
	// closed for good. Otherwise the agent is left to attach again.
	over bool
	// leaving is set by a shutdown, aborted by a crash being played out.
	leaving atomic.Bool
	aborted atomic.Bool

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
// the session's worker. Any earlier link is fenced off. A link resumed from
// a checkpoint goes on where the session's last worker stopped; any other
// starts the agent's part of the session afresh.
func (e *Engine) Attach(ctx context.Context, sessionID string, link Link) error {
	at := link.Checkpoint()
	var gen int64
	err := e.update(ctx, sessionID, func(t *txn) error {
		switch {
		case t.s == nil:
			return NotFound("session", sessionID)
		case t.s.Status == api.SessionStatusClosed || t.s.Status == api.SessionStatusError:
			return conflict(api.CodeSessionClosed, "Session %q is %s.", sessionID, t.s.Status)
		case t.s.Status == api.SessionStatusHibernated || t.s.Status == api.SessionStatusQueued:
			// The agent of a session that went to sleep, even if a run
			// already waits to wake it: its compute is on its way out. A
			// session queued for the first time has no agent at all.
			return conflict(api.CodeSessionClosed, "Session %q is %s.", sessionID, t.s.Status)
		}
		if at.Resumed {
			// The checkpoint was read before this change; a worker that
			// was still writing may have moved the session on since.
			state, err := loadCarry(t.s)
			if err != nil {
				return err
			}
			if t.s.LastAppliedRelaySeq != at.Seq || string(state.Link) != string(at.State) {
				return errStale
			}
		} else {
			if err := saveCarry(t.s, carry{Link: at.State}); err != nil {
				return err
			}
			t.s.LastAppliedRelaySeq = at.Seq
			// The sandbox is there, and with it what can be watched.
			if err := t.openViews(); err != nil {
				return err
			}
		}
		t.s.AttachGeneration++
		t.s.LinkLostAt = nil
		gen = t.s.AttachGeneration
		t.touch()
		return nil
	})
	if err != nil {
		var ee *Error
		if errors.As(err, &ee) {
			link.Close()
		} else {
			link.Detach()
		}
		return err
	}
	link.Ack(at.Seq)
	w := &worker{e: e, id: sessionID, gen: gen, link: link, stop: make(chan struct{}), seq: at.Seq, acked: at.Seq, linkState: at.State}
	e.mu.Lock()
	if e.stopped {
		e.mu.Unlock()
		link.Detach()
		return errors.New("engine: stopped")
	}
	old := e.workers[sessionID]
	e.workers[sessionID] = w
	e.workersWG.Add(1)
	e.mu.Unlock()
	if old != nil {
		old.shutdown()
	}
	go w.run(at.Resumed)
	return nil
}

// shutdown makes the worker drop its link and exit, without touching state.
func (w *worker) shutdown() { w.stopOnce.Do(func() { close(w.stop) }) }

func (w *worker) run(resumed bool) {
	defer w.e.workersWG.Done()
	defer func() {
		switch {
		case w.aborted.Load():
			// A crash says nothing to anyone.
			if a, ok := w.link.(interface{ Abort() }); ok {
				a.Abort()
			} else {
				w.link.Detach()
			}
		case w.over:
			w.link.Close()
		default:
			w.link.Detach()
		}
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

	alive := true
	if resumed {
		alive = w.recover()
	}
	alive = alive && w.sync()
	for alive {
		timer.Reset(w.nextTimer())
		select {
		case <-w.stop:
			if w.leaving.Load() {
				w.unlink()
			}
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

// state is what the worker carries, as it stands.
func (w *worker) state() carry {
	return carry{
		Open: w.open, Link: w.linkState, Usage: w.usage, Reported: w.reported, Result: w.result, Asks: w.asks,
		Suspended: w.suspended, HeldEvents: w.heldEvents, HeldAsks: w.heldAsks, HeldEnd: w.heldEnd, Draining: w.draining,
	}
}

// save stores what the worker carries and how far into the agent's messages
// that reaches. It is part of every transaction of the worker, so that the
// two never disagree with the events written.
func (w *worker) save(t *txn, c carry) error {
	c.Link = w.linkState
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	if string(raw) != string(t.s.TranslatorState) || t.s.LastAppliedRelaySeq != w.seq {
		t.s.TranslatorState, t.s.LastAppliedRelaySeq = raw, w.seq
		t.touch()
	}
	return nil
}

// recover puts a worker where the session's last one stopped: its state
// from the session row, and whatever that worker may not have got to tell
// the agent, said again. The agent's relay passes on only what is new.
func (w *worker) recover() bool {
	var run *store.Run
	var answers []answer
	var c carry
	// Read only: the worker has nothing of its own to store yet.
	err := w.e.update(w.e.ctx, w.id, func(t *txn) error {
		if t.s == nil || t.s.AttachGeneration != w.gen {
			return errFenced
		}
		var err error
		if c, err = loadCarry(t.s); err != nil {
			return err
		}
		run, answers = nil, nil
		if t.s.ActiveRunID == "" {
			return nil
		}
		r, err := t.tx.Run(t.s.ActiveRunID)
		if err != nil || r.Status != api.RunStatusRunning {
			return err // a queued run is started the usual way
		}
		run = r
		var input agui.RunAgentInput
		if err := json.Unmarshal(r.Input, &input); err != nil {
			return err
		}
		if w.schema, err = outputSchema(t.s.ProfileSnapshot); err != nil {
			return err
		}
		w.schemaRead = true
		if len(input.Resume) > 0 {
			answers, err = t.answers(r.ID, input.Resume)
		}
		return err
	})
	if err != nil {
		// Without its state the worker can do nothing right; the agent
		// attaches again and the next one tries.
		w.failed(err, "recover")
		return false
	}
	w.open, w.usage, w.reported, w.result, w.asks = c.Open, c.Usage, c.Reported, c.Result, c.Asks
	w.suspended, w.heldEvents, w.heldAsks, w.heldEnd, w.draining = c.Suspended, c.HeldEvents, c.HeldAsks, c.HeldEnd, c.Draining
	if w.draining {
		// Asked to stop again, in case the last worker never got to it.
		w.abandonTurn()
	}
	if run == nil {
		return true
	}
	var input agui.RunAgentInput
	_ = json.Unmarshal(run.Input, &input)
	w.deadline = w.timerAt(*run.DeadlineAt)
	abandoned := false
	switch {
	case len(input.Resume) > 0 && w.suspended:
		// The run was started and its answers never got as far as here.
		if !w.begin(run.ID, answers) {
			return false
		}
	case len(input.Resume) > 0:
		w.runID = run.ID
		// The answers are derived as begin derived them: whether the last
		// worker's were heard, and what its link noted of them, is not known.
		abandoned = abandon(answers)
		for _, a := range answers {
			_ = w.link.Answer(w.e.ctx, a.requestID, a.reply) // again, if it was heard at all
		}
	default:
		w.runID = run.ID
		if err := w.link.StartTurn(w.e.ctx, Turn{RunID: run.ID, Messages: input.Messages, Input: input}); err != nil {
			return w.end(failed(RunErrorAgent, "The agent did not accept the prompt: "+err.Error()), false)
		}
	}
	if w.runID != "" && len(w.asks) > 0 {
		w.interruptAt = time.Now().Add(w.e.cfg.FlushInterval)
	}
	if w.runID != "" && (run.CancelRequestedAt != nil || abandoned) {
		w.stopTurn()
	}
	return true
}

// abandon makes every answer give its question up if one of them does, and
// reports whether it did. Abandoning one question abandons the turn: ACP
// has no way to decline an answer and go on.
func abandon(answers []answer) bool {
	abandoned := false
	for _, a := range answers {
		abandoned = abandoned || a.reply.Cancelled
	}
	if abandoned {
		for i := range answers {
			answers[i].reply = Answer{Cancelled: true}
		}
	}
	return abandoned
}

// unlink stores what the worker has and notes that the session's link is
// gone, so that the reaper knows how long it has been missing.
func (w *worker) unlink() {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(w.e.ctx), 5*time.Second)
	defer cancel()
	err := w.e.update(ctx, w.id, func(t *txn) error {
		if t.s == nil || t.s.AttachGeneration != w.gen {
			return errFenced
		}
		w.written = false
		if t.s.ActiveRunID == w.runID {
			if err := w.write(t); err != nil {
				return err
			}
		}
		if err := w.save(t, w.state()); err != nil {
			return err
		}
		t.s.LinkLostAt = &t.now
		t.touch()
		return nil
	})
	if err == nil {
		w.buf = nil
	} else if !errors.Is(err, errFenced) {
		w.e.log.Warn("link loss not recorded", "session", w.id, "error", err)
	}
}

// timerAt is the moment on this process's clock at which the engine's clock
// reaches at. The worker's timers run on the former; what is stored is
// written by the latter, which a test or a skewed host may set apart.
func (w *worker) timerAt(at time.Time) time.Time {
	return time.Now().Add(at.Sub(w.e.now()))
}

// abandonTurn gives up a turn in flight that nothing waits for any more:
// its open questions are answered as abandoned and the agent is asked to
// stop. Until it has, no other turn starts.
func (w *worker) abandonTurn() {
	var err error
	if a, ok := w.link.(interface{ Abandon(context.Context) error }); ok {
		err = a.Abandon(w.e.ctx)
	} else {
		err = w.link.Cancel(w.e.ctx)
	}
	if err != nil {
		w.e.log.Warn("turn not abandoned", "session", w.id, "error", err)
	}
	w.draining, w.drainAt = true, time.Now().Add(w.e.cfg.StopTimeout)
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

// update is Engine.update with the ownership check every worker write
// needs, and with the worker's state stored beside whatever fn writes. The
// events gathered so far are written first: what is stored of the worker
// never runs ahead of the events it comes from. Once that is committed the
// agent's side is told how far it reaches.
func (w *worker) update(fn func(t *txn) error) error {
	seq := w.seq
	err := w.e.update(w.e.ctx, w.id, func(t *txn) error {
		if t.s == nil || t.s.AttachGeneration != w.gen {
			return errFenced
		}
		w.next, w.written = nil, false
		if t.s.ActiveRunID == w.runID {
			if err := w.write(t); err != nil {
				return err
			}
		}
		if err := fn(t); err != nil {
			return err
		}
		if t.s.AttachGeneration != w.gen {
			return nil // the session ended in fn; nothing is carried on
		}
		if w.next != nil {
			return w.save(t, *w.next)
		}
		return w.save(t, w.state())
	})
	w.next = nil
	if err == nil && w.written {
		w.buf = nil
	}
	w.written = false
	if err == nil && seq > w.acked {
		w.acked = seq
		w.link.Ack(seq)
	}
	return err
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
	var cancel, resume, stale, giveUp bool
	var answers []answer
	// Nothing of the worker's changes before the transaction has committed:
	// it may run more than once, and not to the same end.
	var deadline time.Time
	err := w.update(func(t *txn) error {
		start, cancel, resume, stale, giveUp, answers, w.next = nil, false, false, false, false, nil, nil
		deadline = time.Time{}
		cmds, err := t.tx.Commands()
		if err != nil {
			return err
		}
		if w.suspended && w.runID == "" && t.s.Status != api.SessionStatusAwaitingInterrupt {
			// The turn waits for answers and the session no longer does,
			// unless a run is on its way with them.
			stale = true
			for _, c := range cmds {
				stale = stale && !(c.Kind == store.CommandResume && c.RunID == t.s.ActiveRunID)
			}
		}
		if stale {
			// The run that brought the answers was cancelled before it
			// began. The turn is given up; the agent, unless its turn ended
			// while it waited, has to stop before it takes another.
			giveUp = w.heldEnd == nil
			after := w.state()
			after.Suspended, after.HeldEvents, after.HeldAsks, after.HeldEnd = false, nil, nil, nil
			after.Draining = giveUp || w.draining
			w.next = &after
		}
		for _, c := range cmds {
			switch c.Kind {
			case store.CommandCancel:
				if c.RunID == w.runID && w.runID != "" {
					cancel = true
				}
				t.tx.DeleteCommand(c.ID)
			case store.CommandPrompt, store.CommandResume:
				if w.runID != "" || w.draining || giveUp || start != nil {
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
				deadline = *run.DeadlineAt
				if c.Kind == store.CommandPrompt {
					// A new turn starts from nothing.
					w.next = &carry{}
				}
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
	if stale {
		w.suspended, w.heldEvents, w.heldAsks, w.heldEnd = false, nil, nil, nil
	}
	if giveUp {
		w.abandonTurn()
	}
	if start != nil {
		w.deadline = w.timerAt(deadline)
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
		if abandon(answers) {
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
	if sig.Err != nil && sig.Dropped {
		// Only the connection is gone. The agent attaches again, here or
		// elsewhere, and what it said since the last write comes with it.
		w.e.log.Info("agent link dropped", "session", w.id, "error", sig.Err)
		w.unlink()
		return false
	}
	if sig.Err != nil {
		err := w.update(func(t *txn) error {
			if err := w.write(t); err != nil {
				return err
			}
			return t.failSession(RunErrorAgentLost, "The agent was lost: "+sig.Err.Error())
		})
		w.over = err == nil
		w.failed(err, "agent lost")
		return false
	}
	if sig.Seq > 0 {
		w.seq, w.linkState = sig.Seq, sig.State
	}
	if w.runID == "" && w.suspended && w.draining {
		// The turn outgrew what is kept of it and was given up: the rest of
		// what it does is dropped, and it is over once the agent says so.
		if sig.Ask != nil {
			w.reply(sig.Ask.RequestID, Answer{Cancelled: true})
		}
		if sig.End != nil {
			w.draining, w.drainAt = false, time.Time{}
			return w.sync()
		}
		w.soon()
		return true
	}
	if w.runID == "" && w.suspended && len(w.heldEvents)+len(sig.Events) > maxHeld {
		// Dropping some of it would leave the resuming run with events that
		// do not add up. The turn is given up whole instead, and the run
		// that brings the answers is told why; it waits for the agent to
		// stop, as any run after a turn that was given up.
		w.e.log.Warn("agent turn given up: too much output while awaiting an interrupt", "session", w.id, "held", len(w.heldEvents))
		w.heldAsks = nil
		w.heldEnd = &TurnEnd{Err: &api.RunError{Code: RunErrorAgent, Message: "The agent produced more output while it waited for these answers than is kept; its turn was stopped."}}
		w.abandonTurn()
		if sig.End != nil {
			w.draining, w.drainAt = false, time.Time{}
		}
		w.soon()
		return true
	}
	if w.runID == "" && w.suspended {
		// The turn waits for answers: what it does is kept for the run
		// that brings them.
		w.heldEvents = append(w.heldEvents, sig.Events...)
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
		w.soon()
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
		w.soon()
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
	w.soon()
	return true
}

// soon schedules a write of what the worker has gathered, so that the
// agent's side can let go of it.
func (w *worker) soon() {
	if w.flushAt.IsZero() && (len(w.buf) > 0 || w.seq > w.acked) {
		w.flushAt = time.Now().Add(w.e.cfg.FlushInterval)
	}
}

// write appends the buffered events inside a transaction.
func (w *worker) write(t *txn) error {
	if w.runID == "" || len(w.buf) == 0 || w.written {
		return nil
	}
	if w.next != nil {
		return errors.New("engine: events written after the state they lead to was fixed")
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
	w.written = true
	t.s.LastActivityAt = &t.now
	t.touch()
	// What is open now is what whoever ends the run has to close.
	return w.save(t, w.state())
}

// flush writes the buffered events.
func (w *worker) flush() bool {
	err := w.update(w.write)
	if err != nil {
		// Tried again shortly; the agent's side keeps what is not stored.
		w.flushAt = time.Now().Add(w.e.cfg.PollInterval)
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
	// The state the run's end leaves: nothing open, the turn's usage
	// accounted for, its questions gone.
	after := w.state()
	after.Open, after.Reported, after.Asks, after.Draining = bridge.Open{}, w.usage, nil, stillBusy
	err := w.update(func(t *txn) error {
		w.next = nil
		if err := w.write(t); err != nil {
			return err
		}
		w.next = &after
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
		// Whatever went wrong, the worker cannot keep a run it failed to
		// end. It lets go of the agent, whose next worker starts from what
		// is stored and is told the rest again.
		w.failed(err, "end run")
		return false
	}
	w.runID, w.buf, w.open = "", nil, bridge.Open{}
	w.flushAt, w.deadline, w.graceAt = time.Time{}, time.Time{}, time.Time{}
	w.reported = w.usage
	if closed {
		w.over = true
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
		w.over = err == nil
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
	after := w.state()
	after.Open, after.Reported, after.Asks, after.Suspended = bridge.Open{}, w.usage, nil, true
	err := w.update(func(t *txn) error {
		w.next = nil
		if err := w.write(t); err != nil {
			return err
		}
		w.next = &after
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
