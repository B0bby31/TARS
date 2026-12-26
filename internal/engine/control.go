package engine

import (
	"context"
	"errors"
	"time"

	"github.com/b0bby31/tars/internal/ids"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/api"
)

// Cancel asks for the session's active run to be cancelled. A queued run is
// cancelled at once; a running one is stopped by whoever holds the agent.
func (e *Engine) Cancel(ctx context.Context, sessionID, runID string) (*store.Session, *store.Run, error) {
	var run *store.Run
	var s *store.Session
	err := e.update(ctx, sessionID, func(t *txn) error {
		switch {
		case t.s == nil:
			return NotFound("session", sessionID)
		case t.s.Status == api.SessionStatusClosed || t.s.Status == api.SessionStatusError:
			return conflict(api.CodeSessionClosed, "Session %q is %s.", sessionID, t.s.Status)
		case t.s.ActiveRunID == "":
			return conflict(api.CodeRunNotActive, "Session %q has no active run.", sessionID)
		case runID != "" && runID != t.s.ActiveRunID:
			return conflict(api.CodeRunNotActive, "Run %q is not the active run.", runID)
		}
		var err error
		if run, err = t.activeRun(); err != nil {
			return err
		}
		s = t.s
		if run.Status == api.RunStatusQueued {
			if err := t.endRun(run, cancelled()); err != nil {
				return err
			}
			return t.settle()
		}
		if run.CancelRequestedAt == nil {
			run.CancelRequestedAt = &t.now
			t.tx.PutRun(run)
			t.tx.PutCommand(store.Command{ID: ids.New("cmd"), SessionID: sessionID, Kind: store.CommandCancel, RunID: run.ID, CreatedAt: t.now})
			t.touch()
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return s, run, nil
}

// Close ends the session for good, and with cascade its children. Closing
// a closed session changes nothing about it.
func (e *Engine) Close(ctx context.Context, sessionID string, cascade bool) (*store.Session, error) {
	var s *store.Session
	err := e.update(ctx, sessionID, func(t *txn) error {
		if t.s == nil {
			return NotFound("session", sessionID)
		}
		s = t.s
		t.keepChildren = true // done below, where failures can be seen
		return t.closeSession(false)
	})
	if err != nil {
		return nil, err
	}
	if cascade && s.Status == api.SessionStatusClosed {
		// Also when the session was closed already: an earlier cascade may
		// not have finished.
		if _, ok := maySpawn(s); ok {
			if err := e.closeChildren(ctx, sessionID); err != nil {
				// The caller hears of it and may ask again; meanwhile the
				// children are not left to a caller that has gone.
				e.orphaned(sessionID)
				return nil, err
			}
		}
	}
	return s, nil
}

// admit moves queued sessions to starting while capacity allows, oldest
// first, and starts them. It then takes over the sessions another replica
// was starting when it went away.
func (e *Engine) admit(ctx context.Context) {
	var admitted []*store.Session
	err := e.store.WithAdmission(ctx, func() error {
		admitted = nil
		for {
			if limit := e.cfg.MaxActiveSessions; limit > 0 {
				holding, err := e.store.CountSessions(ctx, api.SessionStatusStarting, api.SessionStatusRunning,
					api.SessionStatusIdle, api.SessionStatusAwaitingInterrupt)
				if err != nil {
					return err
				}
				if holding >= limit {
					return nil
				}
			}
			queued, err := e.store.QueuedSessions(ctx, 1)
			if err != nil || len(queued) == 0 {
				return err
			}
			err = e.update(ctx, queued[0], func(t *txn) error {
				if t.s == nil || t.s.Status != api.SessionStatusQueued {
					return nil
				}
				t.setStatus(api.SessionStatusStarting)
				return t.claimStart(&admitted)
			})
			if err != nil {
				return err
			}
		}
	})
	if err != nil && ctx.Err() == nil {
		e.log.Error("admission", "error", err)
	}
	for _, s := range admitted {
		e.start(s)
	}
	e.adopt(ctx)
}

// claimStart makes this replica the one that starts the session, and adds
// the session to started once that is stored.
func (t *txn) claimStart(started *[]*store.Session) error {
	state, err := loadCarry(t.s)
	if err != nil {
		return err
	}
	state.Start = &startClaim{Owner: t.e.id, At: t.now}
	if err := saveCarry(t.s, state); err != nil {
		return err
	}
	t.touch()
	s := t.s
	t.later(func() { *started = append(*started, s) })
	return nil
}

// startClaimOf returns the claim on a session that is being started, or
// nil when it is not, or its agent has attached.
func startClaimOf(s *store.Session) *startClaim {
	if s == nil || s.Status != api.SessionStatusStarting {
		return nil
	}
	state, err := loadCarry(s)
	if err != nil {
		return nil
	}
	return state.Start
}

// adopt starts the sessions whose start nobody is seeing through: the
// replica that admitted them gave its claim up as it stopped, or has not
// renewed it for StartLease. Provisioning again is safe: a runtime's
// Provision takes over whatever an earlier one left.
func (e *Engine) adopt(ctx context.Context) {
	var adopted []*store.Session
	page := store.Page{Limit: 200}
	for {
		starting, _, next, err := e.store.ListSessions(ctx, store.SessionFilter{Statuses: []api.SessionStatus{api.SessionStatusStarting}}, page)
		if err != nil {
			if ctx.Err() == nil {
				e.log.Error("adopt starting sessions", "error", err)
			}
			return
		}
		for _, s := range starting {
			e.mu.Lock()
			mine := e.starting[s.ID] != nil
			e.mu.Unlock()
			if mine || !e.abandoned(startClaimOf(s), e.now()) {
				continue
			}
			err := e.update(ctx, s.ID, func(t *txn) error {
				// Read again under the lock: another replica may have taken
				// it, or the agent may have attached.
				if !e.abandoned(startClaimOf(t.s), t.now) {
					return nil
				}
				return t.claimStart(&adopted)
			})
			if err != nil && ctx.Err() == nil {
				e.log.Error("adopt starting session", "session", s.ID, "error", err)
			}
		}
		if next == "" {
			break
		}
		page.Cursor = next
	}
	for _, s := range adopted {
		e.log.Info("taking over a session's start", "session", s.ID)
		e.start(s)
	}
}

// abandoned reports whether a claim is there and nobody stands behind it.
func (e *Engine) abandoned(c *startClaim, now time.Time) bool {
	return c != nil && (c.Owner == "" || !c.At.Add(e.cfg.StartLease).After(now))
}

// startWatch is a start this replica is seeing through.
type startWatch struct{ cancel context.CancelFunc }

// start provisions a session this replica has claimed, and keeps the claim
// alive until the agent has attached or the start is over some other way.
func (e *Engine) start(s *store.Session) {
	ctx, cancel := context.WithCancel(e.ctx)
	e.mu.Lock()
	if e.stopped {
		// The claim is left to run out.
		e.mu.Unlock()
		cancel()
		return
	}
	// A start of the same session that is still being watched is of an
	// earlier time the session was let in.
	earlier, watch := e.starting[s.ID], &startWatch{cancel: cancel}
	e.starting[s.ID] = watch
	e.wg.Add(1)
	e.mu.Unlock()
	if earlier != nil {
		earlier.cancel()
	}
	go func() {
		defer e.wg.Done()
		defer cancel()
		defer func() {
			e.mu.Lock()
			if e.starting[s.ID] == watch {
				delete(e.starting, s.ID)
			}
			e.mu.Unlock()
		}()
		provisioned := make(chan error, 1)
		go func() { provisioned <- e.provision(ctx, s) }()
		renew := time.NewTicker(e.cfg.StartLease / 3)
		defer renew.Stop()
		for {
			select {
			case err := <-provisioned:
				provisioned = nil
				if err != nil {
					if ctx.Err() == nil {
						e.failStart(s.ID, err)
						return
					}
					continue // ctx says why
				}
			case <-renew.C:
			case <-ctx.Done():
				if provisioned != nil {
					<-provisioned
				}
				// A replica that is stopping fails nothing: the provision it
				// cut short says nothing about the session. It gives the
				// session up, to be started elsewhere at once.
				if e.ctx.Err() != nil && !e.crashed.Load() {
					e.giveUpStart(s.ID)
				}
				return
			}
			if !e.renewStart(ctx, s.ID) {
				// Attached, over, or another replica's now: whatever this
				// one was still doing is not wanted.
				cancel()
				if provisioned != nil {
					<-provisioned
				}
				return
			}
		}
	}()
}

// ownStart runs fn on a session that this replica is still starting.
func (e *Engine) ownStart(ctx context.Context, sessionID string, fn func(t *txn, state carry) error) (owned bool, err error) {
	err = e.update(ctx, sessionID, func(t *txn) error {
		owned = false
		if c := startClaimOf(t.s); c == nil || c.Owner != e.id {
			return nil
		}
		state, err := loadCarry(t.s)
		if err != nil {
			return err
		}
		owned = true
		return fn(t, state)
	})
	return owned && err == nil, err
}

// renewStart renews this replica's claim. It reports whether the session is
// still this replica's to start; a store that cannot be reached leaves that
// as it was.
func (e *Engine) renewStart(ctx context.Context, sessionID string) bool {
	owned, err := e.ownStart(ctx, sessionID, func(t *txn, state carry) error {
		state.Start.At = t.now
		t.touch()
		return saveCarry(t.s, state)
	})
	if err != nil {
		if ctx.Err() == nil {
			e.log.Warn("renew start claim", "session", sessionID, "error", err)
		}
		return true
	}
	return owned
}

// giveUpStart leaves a session this replica was starting to the others.
func (e *Engine) giveUpStart(sessionID string) {
	owned, err := e.ownStart(context.WithoutCancel(e.ctx), sessionID, func(t *txn, state carry) error {
		state.Start = &startClaim{}
		t.touch()
		return saveCarry(t.s, state)
	})
	if err != nil {
		e.log.Warn("give up start claim", "session", sessionID, "error", err)
	}
	if owned {
		e.store.Wake(store.TopicAdmission)
	}
}

// failStart puts a session this replica could not provision into error. A
// session another replica has taken over is that replica's to judge.
func (e *Engine) failStart(sessionID string, cause error) {
	_, err := e.ownStart(context.WithoutCancel(e.ctx), sessionID, func(t *txn, _ carry) error {
		return t.failSession(RunErrorStartupFailed, "The session could not start: "+cause.Error())
	})
	if err != nil {
		e.log.Error("fail startup", "session", sessionID, "error", err)
	}
}

// Annotate merges keys into a session's runtime map, the diagnostic
// identifiers a runtime wants recorded. A nil value removes a key.
func (e *Engine) Annotate(ctx context.Context, sessionID string, runtime map[string]any) error {
	return e.update(ctx, sessionID, func(t *txn) error {
		if t.s == nil {
			return NotFound("session", sessionID)
		}
		merged := make(map[string]any, len(t.s.Runtime)+len(runtime))
		for k, v := range t.s.Runtime {
			merged[k] = v
		}
		for k, v := range runtime {
			if v == nil {
				delete(merged, k)
			} else {
				merged[k] = v
			}
		}
		t.s.Runtime = merged
		t.touch()
		return nil
	})
}

// StartupFailed tells the engine that a session's agent could not be
// started, for a runtime that finds out after Provision returned.
func (e *Engine) StartupFailed(sessionID string, cause error) { e.failStartup(sessionID, cause) }

// failStartup puts a session that could not start into error.
func (e *Engine) failStartup(sessionID string, cause error) {
	err := e.update(context.WithoutCancel(e.ctx), sessionID, func(t *txn) error {
		if t.s == nil || t.s.Status != api.SessionStatusStarting {
			return nil
		}
		return t.failSession(RunErrorStartupFailed, "The session could not start: "+cause.Error())
	})
	if err != nil {
		e.log.Error("fail startup", "session", sessionID, "error", err)
	}
}

// reap enforces the lifecycle clocks of every session that is due.
func (e *Engine) reap(ctx context.Context) {
	due, err := e.store.DueSessions(ctx, e.now(), 200)
	if err != nil {
		if ctx.Err() == nil {
			e.log.Error("reaper", "error", err)
		}
		return
	}
	for _, id := range due {
		if err := e.update(ctx, id, func(t *txn) error { return t.enforce() }); err != nil && ctx.Err() == nil {
			e.log.Error("reaper", "session", id, "error", err)
		}
	}
}

// enforce applies whichever clock has run out. It re-checks everything under
// the lock, so running it twice or on two replicas is harmless.
func (t *txn) enforce() error {
	if t.s == nil {
		return nil
	}
	t.touch() // the deadline is recomputed even when nothing else changes
	s, cfg := t.s, t.e.cfg
	if s.Status == api.SessionStatusClosed {
		return nil
	}
	if s.ExpiresAt != nil && !s.ExpiresAt.After(t.now) {
		return t.closeSession(true)
	}
	switch s.Status {
	case api.SessionStatusIdle:
		if s.IdleSince != nil && !s.IdleSince.Add(seconds(s.Lifecycle.IdleTTLSeconds)).After(t.now) {
			return t.idleExpired()
		}
	case api.SessionStatusStarting:
		if s.StartingAt != nil && !s.StartingAt.Add(cfg.StartupTimeout).After(t.now) {
			return t.failSession(RunErrorStartupFailed, "The session did not start in time.")
		}
	}
	if since := unsuspended(s); since != nil && !since.Add(cfg.SuspendRetry).After(t.now) {
		id := s.ID
		t.later(func() { t.e.hibernateIdle(id) })
	}
	if s.LinkLostAt != nil && s.Status != api.SessionStatusError && !s.LinkLostAt.Add(cfg.RelayGrace).After(t.now) {
		return t.failSession(RunErrorAgentLost, "The agent's connection was lost and it did not come back.")
	}
	run, err := t.activeRun()
	if err != nil || run == nil {
		return err
	}
	// These are backstops: the worker acts first when it is alive.
	if run.Status == api.RunStatusQueued {
		if s.Status == api.SessionStatusRunning && !run.CreatedAt.Add(t.e.pickupTimeout()).After(t.now) {
			return t.failSession(RunErrorAgentLost, "No agent picked the run up.")
		}
		return nil
	}
	if run.DeadlineAt != nil && !run.DeadlineAt.Add(backstopMargin).After(t.now) {
		if err := t.endRun(run, failed(api.RunErrorTimeout, "The run exceeded its time limit.")); err != nil {
			return err
		}
		return t.failSession(RunErrorAgentLost, "The agent stopped responding.")
	}
	if run.CancelRequestedAt != nil && !run.CancelRequestedAt.Add(cfg.CancelGrace+backstopMargin).After(t.now) {
		if err := t.endRun(run, cancelled()); err != nil {
			return err
		}
		return t.failSession(RunErrorAgentLost, "The agent stopped responding.")
	}
	return nil
}

// prune applies the retention policy.
func (e *Engine) prune(ctx context.Context) {
	out, err := e.store.Prune(ctx, store.Retention{
		Now: e.now(), Events: e.cfg.EventRetention, Fleet: e.cfg.FleetRetention, Sessions: e.cfg.SessionRetention,
	})
	if err != nil {
		if ctx.Err() == nil {
			e.log.Error("prune", "error", err)
		}
		return
	}
	if out != (store.Pruned{}) {
		e.log.Info("pruned", "events", out.Events, "fleetEvents", out.FleetEvents, "sessions", out.Sessions, "idempotencyKeys", out.IdempotencyKeys)
	}
}

// idleExpired applies onIdle.
func (t *txn) idleExpired() error {
	if t.s.Lifecycle.OnIdle == api.OnIdleHibernate && t.e.cfg.Capabilities.Hibernation {
		// Not here: under the admission lock, with the suspension.
		id := t.s.ID
		t.later(func() { t.e.hibernateIdle(id) })
		return nil
	}
	return t.closeSession(false)
}

// Messages returns the canonical conversation with the boundary it reflects:
// the end of the last run, or just before the run that is running. It only
// reads, and takes no lock a worker writing the session's events waits for.
func (e *Engine) Messages(ctx context.Context, sessionID string) (api.MessagesSnapshot, error) {
	out := api.MessagesSnapshot{SessionID: sessionID}
	s, err := e.store.GetSession(ctx, sessionID)
	if errors.Is(err, store.ErrNotFound) {
		return out, NotFound("session", sessionID)
	}
	if err != nil {
		return out, err
	}
	out.LatestRunID, out.Seq = strPtr(s.LastCompletedRunID), s.LastTerminalSeq
	if s.ActiveRunID != "" {
		run, err := e.store.GetRun(ctx, sessionID, s.ActiveRunID)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return out, err
		}
		// A run that ended since the session was read leaves the boundary
		// where it was before the run began, which is as true a snapshot.
		if err == nil && run.Status == api.RunStatusRunning {
			out.Seq = run.StartSeq - 1
		}
	}
	// Only a run adds messages, and at or after its RUN_STARTED: everything
	// up to the boundary is the conversation as it stood there, whatever
	// has been written since the rows above were read.
	out.Messages, err = e.store.ListMessages(ctx, sessionID, out.Seq+1)
	if errors.Is(err, store.ErrNotFound) {
		return out, NotFound("session", sessionID)
	}
	return out, err
}
