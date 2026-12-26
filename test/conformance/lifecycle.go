package conformance

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

func init() {
	scripted := all(needsSessions, needsScripted)
	register(
		Check{Name: "lifecycle/one-shot", Needs: scripted, Run: checkOneShot},
		Check{Name: "lifecycle/run-timeout", Needs: scripted, Run: checkRunTimeout},
		Check{Name: "lifecycle/idle-ttl", Needs: scripted, Run: checkIdleTTL},
		Check{Name: "lifecycle/max-lifetime", Needs: scripted, Run: checkMaxLifetime},
	)
}

func checkOneShot(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("oneshot")
	defer e.closeSession(ctx, thread)
	if _, err := e.runStream(ctx, runInput(thread, "r1", []any{userMessage("u1", say("only answer"))}, object{"lifecycle": object{"idleTtlSeconds": 0}})); err != nil {
		return err
	}
	// With idleTtlSeconds 0 the session closes as soon as its run finishes.
	sess, err := e.sessionStatus(ctx, thread, api.SessionStatusClosed)
	if err != nil {
		return err
	}
	if sess.ClosedAt == nil || sess.ActiveRunID != nil {
		p.addf("the one-shot session has closedAt %v and activeRunId %v", sess.ClosedAt, sess.ActiveRunID)
	}
	res, err := e.Do(ctx, http.MethodPost, "/v1/sessions", runInput(thread, "r2", []any{userMessage("u1", "x"), userMessage("u2", "y")}, nil))
	if err := expectError(res, err, http.StatusConflict, api.CodeSessionClosed); err != nil {
		p.addf("a run after the one-shot session closed: %v", err)
	}
	// Its history stays readable.
	if snapshot, err := e.messages(ctx, thread); err != nil {
		p.add(err)
	} else if len(snapshot.Messages) != 2 {
		p.addf("the closed session has %d messages, want 2", len(snapshot.Messages))
	}
	return p.err()
}

func checkRunTimeout(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("timeout")
	defer e.closeSession(ctx, thread)
	started := time.Now()
	s, err := e.hanging(ctx, thread, "r1", object{"lifecycle": object{"runTimeoutSeconds": 1}})
	if err != nil {
		return err
	}
	defer s.Close()
	events, ended, err := e.read(s, nil)
	if err != nil {
		return err
	}
	p.add(wellOrdered(events))
	last := events[len(events)-1]
	if !ended || last.Type != agui.EventTypeRunError || last.str("code") != api.RunErrorTimeout {
		p.addf("a run past its timeout ended with %s code %q, want RUN_ERROR %s", last.Type, last.str("code"), api.RunErrorTimeout)
	}
	if elapsed := time.Since(started); elapsed < 900*time.Millisecond {
		p.addf("the run timed out after %s, before its 1s limit", elapsed)
	}
	r, err := e.run(ctx, thread, "r1")
	if err != nil {
		return err
	}
	if r.Status != api.RunStatusTimedOut || r.Error == nil || r.Error.Code != api.RunErrorTimeout {
		p.addf("the timed-out run is %s with error %+v", r.Status, r.Error)
	}
	// A timeout ends the run, not the session.
	if _, err := e.sessionStatus(ctx, thread, api.SessionStatusIdle); err != nil {
		p.add(err)
	}
	return p.err()
}

func checkIdleTTL(ctx context.Context, e *Env) error {
	thread := newID("idle")
	defer e.closeSession(ctx, thread)
	if _, err := e.runStream(ctx, runInput(thread, "r1", []any{userMessage("u1", say("brief"))}, object{"lifecycle": object{"idleTtlSeconds": 1}})); err != nil {
		return err
	}
	idleAt := time.Now()
	sess, err := e.session(ctx, thread)
	if err != nil {
		return err
	}
	if sess.Status != api.SessionStatusIdle {
		return fmt.Errorf("the session is %s right after its run, want idle", sess.Status)
	}
	if _, err := e.sessionStatus(ctx, thread, api.SessionStatusClosed); err != nil {
		return err
	}
	if waited := time.Since(idleAt); waited < 800*time.Millisecond {
		return fmt.Errorf("the session closed %s after going idle, before its 1s idle TTL", waited)
	}
	return nil
}

func checkMaxLifetime(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("lifetime")
	defer e.closeSession(ctx, thread)
	s, err := e.hanging(ctx, thread, "r1", object{"lifecycle": object{"maxLifetimeSeconds": 1}})
	if err != nil {
		return err
	}
	defer s.Close()
	events, ended, err := e.read(s, nil)
	if err != nil {
		return err
	}
	p.add(wellOrdered(events))
	last := events[len(events)-1]
	if !ended || last.Type != agui.EventTypeRunError || last.str("code") != api.RunErrorSessionExpired {
		p.addf("a run cut off by the session's lifetime ended with %s code %q, want RUN_ERROR %s", last.Type, last.str("code"), api.RunErrorSessionExpired)
	}
	r, err := e.run(ctx, thread, "r1")
	if err != nil {
		return err
	}
	if r.Status != api.RunStatusFailed {
		p.addf("the expired run is %s, want failed", r.Status)
	}
	sess, err := e.sessionStatus(ctx, thread, api.SessionStatusClosed)
	if err != nil {
		return err
	}
	if sess.ClosedAt == nil {
		p.addf("the expired session has no closedAt")
	}
	return p.err()
}

var _ = fakeharness.Step{}
