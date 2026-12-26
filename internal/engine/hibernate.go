package engine

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// Suspender is a Runtime that can take a session's compute away and keep
// what the session needs to go on: its workspace and its agent's own
// record of the conversation. Provision brings the compute back.
type Suspender interface {
	Suspend(ctx context.Context, sessionID string) error
}

// ProfileHibernates reports whether sessions of a profile can hibernate:
// capabilities.custom.hibernation. A profile says so when its sandboxes
// keep their volumes across a suspension.
func ProfileHibernates(p api.Profile) bool {
	on, _ := p.Capabilities.Custom["hibernation"].(bool)
	return on
}

// hibernate gives up an idle session's compute and keeps the session. The
// agent link's last state stays on the row: it names the agent's own
// session, which is loaded again when the session wakes. The caller holds
// the admission lock and suspends the compute before letting it go.
func (t *txn) hibernate() error {
	state, err := loadCarry(t.s)
	if err != nil {
		return err
	}
	if err := saveCarry(t.s, carry{Rehydrate: state.Link, Unsuspended: &t.now}); err != nil {
		return err
	}
	t.setStatus(api.SessionStatusHibernated)
	t.s.AttachGeneration++
	t.s.LinkLostAt = nil
	if err := t.closeViews(); err != nil {
		return err
	}
	return t.dropCommands("")
}

// unsuspended reports whether a session sleeps, or waits to wake, with
// compute the runtime has not taken away yet, and since when.
func unsuspended(s *store.Session) *time.Time {
	if s.Status != api.SessionStatusHibernated && s.Status != api.SessionStatusQueued {
		return nil
	}
	state, err := loadCarry(s)
	if err != nil {
		return nil
	}
	return state.Unsuspended
}

// hibernateIdle hibernates a session whose idle time is up, or asks again
// for a suspension that did not happen.
//
// Both are done under the admission lock. A run that wakes the session
// queues it at any moment, but no replica starts it, and so none asks for
// its compute back, before the suspension has ended: the two cannot reach
// the runtime in the wrong order.
//
// The lock stops all admission, so the suspension gets SuspendRetry and no
// longer; one that takes longer is asked for again. The reaper finds the
// session due on every pass meanwhile: one attempt at a time is enough.
func (e *Engine) hibernateIdle(sessionID string) {
	sus, ok := e.runtime.(Suspender)
	e.mu.Lock()
	if e.stopped || !ok || e.hibernating[sessionID] {
		e.mu.Unlock()
		return
	}
	e.hibernating[sessionID] = true
	e.wg.Add(1)
	e.mu.Unlock()
	go func() {
		defer e.wg.Done()
		defer func() {
			e.mu.Lock()
			delete(e.hibernating, sessionID)
			e.mu.Unlock()
		}()
		ctx := context.WithoutCancel(e.ctx)
		err := e.store.WithAdmission(ctx, func() error {
			due := false
			err := e.update(ctx, sessionID, func(t *txn) error {
				due = false
				if t.s == nil {
					return nil
				}
				s := t.s
				switch {
				case s.Status == api.SessionStatusIdle && s.IdleSince != nil && s.Lifecycle.OnIdle == api.OnIdleHibernate &&
					!s.IdleSince.Add(seconds(s.Lifecycle.IdleTTLSeconds)).After(t.now):
					t.later(func() { due = true })
					return t.hibernate()
				case unsuspended(s) != nil && !unsuspended(s).Add(e.cfg.SuspendRetry).After(t.now):
					state, err := loadCarry(s)
					if err != nil {
						return err
					}
					state.Unsuspended = &t.now
					t.touch()
					t.later(func() { due = true })
					return saveCarry(s, state)
				}
				return nil
			})
			if err != nil || !due {
				return err
			}
			e.mu.Lock()
			w := e.workers[sessionID]
			e.mu.Unlock()
			if w != nil {
				w.shutdown()
			}
			bounded, cancel := context.WithTimeout(ctx, e.cfg.SuspendRetry)
			err = sus.Suspend(bounded, sessionID)
			cancel()
			if err != nil {
				return err
			}
			return e.update(ctx, sessionID, func(t *txn) error {
				if t.s == nil || unsuspended(t.s) == nil {
					return nil
				}
				state, err := loadCarry(t.s)
				if err != nil {
					return err
				}
				state.Unsuspended = nil
				t.touch()
				return saveCarry(t.s, state)
			})
		})
		if err != nil {
			e.log.Warn("hibernate", "session", sessionID, "error", err)
		}
		e.store.Wake(store.TopicAdmission) // it holds no slot any more
	}()
}

// provision asks the runtime for a session's compute. A session waking
// from a suspension that never happened has that done first, so that what
// comes up is a new agent and not what is left of the old one. That it was
// done is stored before the compute is asked for: a replica that takes the
// start over then does not suspend what this one brought up.
func (e *Engine) provision(ctx context.Context, s *store.Session) error {
	if state, err := loadCarry(s); err == nil && state.Unsuspended != nil {
		if sus, ok := e.runtime.(Suspender); ok {
			if err := sus.Suspend(ctx, s.ID); err != nil {
				return err
			}
		}
		owned, err := e.ownStart(ctx, s.ID, func(t *txn, state carry) error {
			state.Unsuspended = nil
			t.touch()
			return saveCarry(t.s, state)
		})
		if err != nil {
			return err
		}
		if !owned {
			return errors.New("the session is no longer this replica's to start")
		}
	}
	return e.runtime.Provision(ctx, s)
}

// Rehydration is what a session that had an agent before brings to its
// next one.
type Rehydration struct {
	// Link is the state of the agent link the session had last, as the
	// link wrote it. It is nil for a session that never hibernated.
	Link json.RawMessage
	// Messages is the conversation so far, for an agent that cannot load
	// its own record of it.
	Messages []agui.Message
}

// Rehydrate returns what the agent of a waking session should be set up
// from, or nil for a session that is not waking.
func (e *Engine) Rehydrate(ctx context.Context, sessionID string) (*Rehydration, error) {
	s, err := e.store.GetSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	state, err := loadCarry(s)
	if err != nil || len(state.Rehydrate) == 0 {
		return nil, err
	}
	snapshot, err := e.Messages(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	return &Rehydration{Link: state.Rehydrate, Messages: snapshot.Messages}, nil
}
