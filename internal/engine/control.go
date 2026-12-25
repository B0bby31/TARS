package engine

import (
	"context"
	"errors"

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
// first, and provisions them.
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
				s := t.s
				t.later(func() { admitted = append(admitted, s) })
				return nil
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
		e.mu.Lock()
		if e.stopped {
			e.mu.Unlock()
			return
		}
		e.wg.Add(1)
		e.mu.Unlock()
		go func() {
			defer e.wg.Done()
			// A replica that is stopping fails nothing: the provision it cut
			// short says nothing about the session, which starts elsewhere.
			if err := e.provision(e.ctx, s); err != nil && e.ctx.Err() == nil {
				e.failStartup(s.ID, err)
			}
		}()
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
