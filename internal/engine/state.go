package engine

import (
	"encoding/json"
	"sort"
	"time"

	"github.com/b0bby31/tars/internal/bridge"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// backstopMargin is how long after a worker should have acted the reaper
// acts in its place.
const backstopMargin = 5 * time.Second

// pickupTimeout is how long a run accepted by a session with an agent may
// wait to be started. It allows for an agent still stopping its last turn.
func (e *Engine) pickupTimeout() time.Duration {
	return e.cfg.CancelGrace + e.cfg.StopTimeout + backstopMargin
}

func seconds(n int64) time.Duration { return time.Duration(n) * time.Second }

// touch marks the session as changed, so it is saved with the transaction.
func (t *txn) touch() { t.dirty = true }

func (t *txn) reducer() (*bridge.Reducer, error) {
	if t.red == nil {
		red, err := bridge.NewReducer(t.tx)
		if err != nil {
			return nil, err
		}
		t.red = red
	}
	return t.red, nil
}

// finish completes the transaction: derived rows, the session row with its
// next deadline, and the fleet event for a visible change.
func (t *txn) finish() error {
	if t.red != nil {
		if err := t.red.Flush(); err != nil {
			return err
		}
	}
	if t.s == nil || !t.dirty {
		return nil
	}
	var active *store.Run
	if t.s.ActiveRunID != "" {
		run, err := t.tx.Run(t.s.ActiveRunID)
		if err != nil {
			return err
		}
		active = run
	}
	t.s.NextDeadlineAt = t.e.nextDeadline(t.s, active)
	t.tx.PutSession(t.s)
	o := t.orig
	if o == nil || o.Status != t.s.Status || o.ActiveRunID != t.s.ActiveRunID || o.PendingInterruptCount != t.s.PendingInterruptCount {
		t.fleetSession()
	}
	return nil
}

// nextDeadline is the earliest moment the reaper has something to do.
func (e *Engine) nextDeadline(s *store.Session, active *store.Run) *time.Time {
	if s.Status == api.SessionStatusClosed {
		return nil
	}
	var next *time.Time
	consider := func(at time.Time) {
		if next == nil || at.Before(*next) {
			next = &at
		}
	}
	if s.ExpiresAt != nil {
		consider(*s.ExpiresAt)
	}
	switch s.Status {
	case api.SessionStatusIdle:
		if s.IdleSince != nil {
			consider(s.IdleSince.Add(seconds(s.Lifecycle.IdleTTLSeconds)))
		}
	case api.SessionStatusStarting:
		if s.StartingAt != nil {
			consider(s.StartingAt.Add(e.cfg.StartupTimeout))
		}
	}
	if since := unsuspended(s); since != nil {
		consider(since.Add(e.cfg.SuspendRetry))
	}
	if active != nil && active.Status == api.RunStatusQueued && s.Status == api.SessionStatusRunning {
		consider(active.CreatedAt.Add(e.pickupTimeout()))
	}
	if s.LinkLostAt != nil && s.Status != api.SessionStatusError {
		consider(s.LinkLostAt.Add(e.cfg.RelayGrace))
	}
	if active != nil && active.Status == api.RunStatusRunning {
		if active.DeadlineAt != nil {
			consider(active.DeadlineAt.Add(backstopMargin))
		}
		if active.CancelRequestedAt != nil {
			consider(active.CancelRequestedAt.Add(e.cfg.CancelGrace + backstopMargin))
		}
	}
	return next
}

func strPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func (t *txn) fleetSession() {
	ev := api.SessionUpdatedEvent{
		Type: api.FleetSessionUpdated, SessionID: t.s.ID, Timestamp: rfc3339(t.now),
		Status: t.s.Status, ActiveRunID: strPtr(t.s.ActiveRunID),
		PendingInterruptCount: agui.Ptr(int64(t.s.PendingInterruptCount)),
	}
	t.tx.AppendFleet(api.FleetSessionUpdated, func(seq int64) json.RawMessage {
		ev.Seq = seq
		raw, _ := json.Marshal(ev)
		return raw
	})
}

func (t *txn) fleetRun(run *store.Run) {
	ev := api.RunUpdatedEvent{Type: api.FleetRunUpdated, SessionID: run.SessionID, Timestamp: rfc3339(t.now), RunID: run.ID, Status: run.Status}
	t.tx.AppendFleet(api.FleetRunUpdated, func(seq int64) json.RawMessage {
		ev.Seq = seq
		raw, _ := json.Marshal(ev)
		return raw
	})
}

// orphan sees to the children of a session that is ending, however it
// ends: they are closed once the change has committed. Close does this
// itself when asked to cascade, so that it can report failures.
func (t *txn) orphan() {
	t.s.ControlTokenHash = ""
	if _, ok := maySpawn(t.s); !ok || t.keepChildren {
		return
	}
	id, e := t.s.ID, t.e
	t.later(func() { e.orphaned(id) })
}

// openInterrupt records a pending interrupt and announces it.
func (t *txn) openInterrupt(i *store.Interrupt) {
	t.tx.PutInterrupt(i)
	t.s.PendingInterruptCount++
	ev := api.InterruptCreatedEvent{
		Type: api.FleetInterruptCreated, SessionID: i.SessionID, Timestamp: rfc3339(t.now),
		RunID: i.RunID, InterruptID: i.ID, Reason: i.Interrupt.Reason,
	}
	t.tx.AppendFleet(api.FleetInterruptCreated, func(seq int64) json.RawMessage {
		ev.Seq = seq
		raw, _ := json.Marshal(ev)
		return raw
	})
	t.touch()
}

// closeInterrupt records how a pending interrupt ended and announces it.
// runID is the resuming run, or the interrupt's own when there is none.
func (t *txn) closeInterrupt(i *store.Interrupt, status, runID, by string) {
	i.Status, i.ResolvedAt, i.ResolvedByRun, i.ResolvedBy = status, &t.now, runID, by
	t.tx.PutInterrupt(i)
	if t.s.PendingInterruptCount > 0 {
		t.s.PendingInterruptCount--
	}
	if runID == "" {
		runID = i.RunID
	}
	ev := api.InterruptResolvedEvent{
		Type: api.FleetInterruptResolved, SessionID: i.SessionID, Timestamp: rfc3339(t.now),
		RunID: runID, InterruptID: i.ID, Status: status,
	}
	t.tx.AppendFleet(api.FleetInterruptResolved, func(seq int64) json.RawMessage {
		ev.Seq = seq
		raw, _ := json.Marshal(ev)
		return raw
	})
	t.touch()
}

// pendingInterrupts returns the session's pending interrupts, oldest first.
func (t *txn) pendingInterrupts() ([]*store.Interrupt, error) {
	list, err := t.tx.Interrupts(store.InterruptPending)
	if err != nil {
		return nil, err
	}
	sort.Slice(list, func(i, j int) bool {
		if !list[i].CreatedAt.Equal(list[j].CreatedAt) {
			return list[i].CreatedAt.Before(list[j].CreatedAt)
		}
		return list[i].ID < list[j].ID
	})
	return list, nil
}

// abandonInterrupts cancels every pending interrupt of a session that is
// ending, so inboxes clear.
func (t *txn) abandonInterrupts() error {
	list, err := t.pendingInterrupts()
	if err != nil {
		return err
	}
	for _, i := range list {
		t.closeInterrupt(i, store.InterruptCancelled, "", "")
	}
	t.s.PendingInterruptCount = 0
	return nil
}

// answers returns what the agent is to be told for the interrupts a
// resuming run answered.
func (t *txn) answers(runID string, resume []agui.ResumeEntry) ([]answer, error) {
	all, err := t.tx.Interrupts("")
	if err != nil {
		return nil, err
	}
	byID := map[string]*store.Interrupt{}
	for _, i := range all {
		byID[i.ID] = i
	}
	var out []answer
	for _, r := range resume {
		i := byID[r.InterruptID]
		if i == nil || i.ResolvedByRun != runID {
			continue
		}
		out = append(out, answer{requestID: i.AgentRequestID, reply: Answer{Cancelled: r.Status != store.InterruptResolved, Payload: r.Payload}})
	}
	return out, nil
}

// emit appends one AG-UI event.
func (t *txn) emit(runID string, typ agui.EventType, ev any) int64 {
	raw, err := json.Marshal(ev)
	if err != nil {
		panic("engine: event does not marshal: " + err.Error())
	}
	return t.tx.AppendEvent(runID, typ, raw)
}

// setStatus changes the session's status and the clocks that follow from it.
func (t *txn) setStatus(status api.SessionStatus) {
	t.touch()
	if t.s.Status == status {
		return
	}
	t.s.Status = status
	t.s.IdleSince = nil
	switch status {
	case api.SessionStatusIdle:
		t.s.IdleSince = &t.now
	case api.SessionStatusStarting:
		t.s.StartingAt = &t.now
	case api.SessionStatusRunning:
		if t.s.StartedAt == nil {
			t.s.StartedAt = &t.now
		}
	}
}

// startRun appends RUN_STARTED and makes the run running. The messages the
// run introduces join the conversation here, at the event that carries them.
func (t *txn) startRun(run *store.Run) error {
	var input agui.RunAgentInput
	if err := json.Unmarshal(run.Input, &input); err != nil {
		return err
	}
	seq := t.emit(run.ID, agui.EventTypeRunStarted, agui.RunStartedEvent{
		Timestamp: msOf(t.now), ThreadID: t.s.ID, RunID: run.ID, ParentRunID: run.ParentRunID, Input: &input,
	})
	red, err := t.reducer()
	if err != nil {
		return err
	}
	for _, m := range input.Messages {
		if err := red.Add(seq, run.ID, m); err != nil {
			return err
		}
	}
	deadline := t.now.Add(seconds(t.s.Lifecycle.RunTimeoutSeconds))
	run.Status, run.StartSeq, run.StartedAt, run.DeadlineAt = api.RunStatusRunning, seq, &t.now, &deadline
	t.s.LastActivityAt = &t.now
	t.tx.PutRun(run)
	t.fleetRun(run)
	t.touch()
	return t.announceViews(run.ID)
}

// ending is how a run ends: with RUN_FINISHED carrying outcome, or with
// RUN_ERROR when err is set.
type ending struct {
	status  api.RunStatus
	outcome string
	result  json.RawMessage
	err     *api.RunError
	usage   []agui.TokenUsage
	// interrupts are the questions of an "interrupt" outcome.
	interrupts []agui.Interrupt
}

func cancelled() ending {
	return ending{status: api.RunStatusCancelled, outcome: "cancelled"}
}

func failed(code, message string) ending {
	status := api.RunStatusFailed
	if code == api.RunErrorTimeout {
		status = api.RunStatusTimedOut
	}
	return ending{status: status, err: &api.RunError{Code: code, Message: message}}
}

// endRun appends the run's terminal event, after closing whatever its events
// left open, and records the outcome. A queued run that ends with
// RUN_FINISHED gets its RUN_STARTED first, so it is a complete AG-UI run; one
// that ends with RUN_ERROR has that as its only event.
func (t *txn) endRun(run *store.Run, end ending) error {
	if run.Status == api.RunStatusQueued && end.err == nil {
		if err := t.startRun(run); err != nil {
			return err
		}
	}
	// Whoever ends the run closes what its events left open, from what the
	// session's worker stored; the rest of that belongs to the worker.
	state, err := loadCarry(t.s)
	if err != nil {
		return err
	}
	for _, c := range state.Open.CloseAll(t.now.UnixMilli()) {
		t.tx.AppendEvent(run.ID, c.Type, c.Payload)
	}
	state.Open = bridge.Open{}
	if err := saveCarry(t.s, state); err != nil {
		return err
	}

	var seq int64
	if end.err != nil {
		seq = t.emit(run.ID, agui.EventTypeRunError, agui.RunErrorEvent{
			Timestamp: msOf(t.now), Message: end.err.Message, Code: end.err.Code, Usage: end.usage,
		})
		run.Error = end.err
	} else {
		outcome := &agui.RunFinishedOutcome{Type: end.outcome, Interrupts: end.interrupts}
		seq = t.emit(run.ID, agui.EventTypeRunFinished, agui.RunFinishedEvent{
			Timestamp: msOf(t.now), ThreadID: t.s.ID, RunID: run.ID, Result: end.result, Outcome: outcome, Usage: end.usage,
		})
		run.Outcome, run.Result = outcome, end.result
	}
	if run.StartSeq == 0 {
		run.StartSeq = seq
	}
	run.Status, run.FinishedAt, run.Usage = end.status, &t.now, end.usage
	t.tx.PutRun(run)
	t.fleetRun(run)

	t.s.ActiveRunID = ""
	t.s.LastCompletedRunID, t.s.LastTerminalSeq, t.s.LastActivityAt = run.ID, seq, &t.now
	t.s.Usage = addUsage(t.s.Usage, end.usage)
	t.touch()
	return t.dropCommands(run.ID)
}

// dropCommands deletes the commands of one run, or all when runID is empty.
func (t *txn) dropCommands(runID string) error {
	cmds, err := t.tx.Commands()
	if err != nil {
		return err
	}
	for _, c := range cmds {
		if runID == "" || c.RunID == runID {
			t.tx.DeleteCommand(c.ID)
		}
	}
	return nil
}

// settle moves the session to where it belongs once its run has ended
// without an interrupt.
func (t *txn) settle() error {
	switch {
	case t.s.Lifecycle.IdleTTLSeconds == 0:
		// One-shot, whatever onIdle says: api-spec.md §3.3 has the session
		// close once its run ends.
		return t.closeSession(false)
	case t.s.Status == api.SessionStatusRunning:
		t.setStatus(api.SessionStatusIdle)
	case t.s.Status == api.SessionStatusQueued && t.s.AttachGeneration > 0:
		// It had an agent before, so it is queued to wake, and its run is
		// gone before it was let in: with nothing to wake for it sleeps on
		// rather than take a sandbox. A session queued for the first time
		// keeps its place.
		t.setStatus(api.SessionStatusHibernated)
	}
	return nil
}

// activeRun returns the session's active run, or nil.
func (t *txn) activeRun() (*store.Run, error) {
	if t.s.ActiveRunID == "" {
		return nil, nil
	}
	return t.tx.Run(t.s.ActiveRunID)
}

// closeSession ends the session for good. An active run is cancelled, or
// fails with SESSION_EXPIRED when the lifetime has run out.
func (t *txn) closeSession(expired bool) error {
	if t.s.Status == api.SessionStatusClosed {
		return nil
	}
	run, err := t.activeRun()
	if err != nil {
		return err
	}
	if run != nil {
		end := cancelled()
		if expired {
			end = failed(api.RunErrorSessionExpired, "The session reached its maximum lifetime.")
		}
		if err := t.endRun(run, end); err != nil {
			return err
		}
	}
	if err := t.abandonInterrupts(); err != nil {
		return err
	}
	t.orphan()
	t.setStatus(api.SessionStatusClosed)
	t.s.ClosedAt = &t.now
	return t.detach()
}

// failSession puts the session into error. An active run fails with code.
func (t *txn) failSession(code, message string) error {
	run, err := t.activeRun()
	if err != nil {
		return err
	}
	if run != nil {
		if err := t.endRun(run, failed(code, message)); err != nil {
			return err
		}
	}
	if err := t.abandonInterrupts(); err != nil {
		return err
	}
	t.orphan()
	t.setStatus(api.SessionStatusError)
	t.s.ErrorMessage = message
	return t.detach()
}

// detach takes the session away from whoever holds its agent link and frees
// its compute once the change has committed.
func (t *txn) detach() error {
	t.s.AttachGeneration++
	t.s.LinkLostAt = nil
	id := t.s.ID
	t.later(func() { t.e.release(id) })
	if err := t.closeViews(); err != nil {
		return err
	}
	return t.dropCommands("")
}

// addUsage adds a run's usage to a session's, per provider and model.
func addUsage(total, add []agui.TokenUsage) []agui.TokenUsage {
	sum := func(a, b *int64) *int64 {
		if b == nil {
			return a
		}
		if a == nil {
			return agui.Ptr(*b)
		}
		return agui.Ptr(*a + *b)
	}
	for _, u := range add {
		found := false
		for i := range total {
			if total[i].Provider == u.Provider && total[i].Model == u.Model {
				tu := &total[i]
				tu.InputTokens = sum(tu.InputTokens, u.InputTokens)
				tu.OutputTokens = sum(tu.OutputTokens, u.OutputTokens)
				tu.TotalTokens = sum(tu.TotalTokens, u.TotalTokens)
				tu.ReasoningTokens = sum(tu.ReasoningTokens, u.ReasoningTokens)
				tu.CachedInputTokens = sum(tu.CachedInputTokens, u.CachedInputTokens)
				tu.CacheWriteInputTokens = sum(tu.CacheWriteInputTokens, u.CacheWriteInputTokens)
				found = true
			}
		}
		if !found {
			total = append(total, u)
		}
	}
	return total
}
