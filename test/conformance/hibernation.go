package conformance

import (
	"context"
	"fmt"
	"net/http"

	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

func init() {
	register(Check{Name: "sessions/hibernate", Needs: all(needsSessions, needsHibernation), Run: checkHibernate})
}

// checkHibernate: a session with onIdle "hibernate" goes to hibernated
// when its idle time is up, keeps its conversation and its event log while
// it sleeps, and is woken by the next run, whose events follow the first
// run's without a gap or a repeat.
func checkHibernate(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("nap")
	defer e.closeSession(ctx, thread)
	nap := object{"lifecycle": object{"onIdle": "hibernate", "idleTtlSeconds": 1}}
	res, err := e.Do(ctx, http.MethodPost, "/v1/sessions", runInput(thread, "r1", []any{userMessage("u1", "hello")}, nap),
		WithHeader("Accept", "application/json"))
	if err != nil {
		return err
	}
	if res.Status == http.StatusUnprocessableEntity {
		return skipf("the default profile's sessions do not hibernate")
	}
	if err := expectStatus(res, nil, http.StatusAccepted); err != nil {
		return err
	}
	if _, err := e.runDone(ctx, thread, "r1"); err != nil {
		return err
	}
	asleep, err := e.sessionStatus(ctx, thread, api.SessionStatusHibernated)
	if err != nil {
		return err
	}
	if asleep.ActiveRunID != nil {
		p.addf("a hibernated session has activeRunId %q", *asleep.ActiveRunID)
	}
	before, err := e.messages(ctx, thread)
	if err != nil {
		return err
	}
	if len(before.Messages) == 0 {
		p.addf("a hibernated session has no messages")
	}
	first, err := e.logOf(ctx, thread, "r1")
	if err != nil {
		return err
	}
	res, err = e.Do(ctx, http.MethodPost, "/v1/sessions/"+thread+"/cancel", nil)
	if err := expectError(res, err, http.StatusConflict, api.CodeRunNotActive); err != nil {
		p.addf("cancelling in a hibernated session: %v", err)
	}

	history, err := e.history(ctx, thread, userMessage("u2", "and again"))
	if err != nil {
		return err
	}
	if _, err := e.submit(ctx, runInput(thread, "r2", history, nil)); err != nil {
		return err
	}
	second, err := e.runDone(ctx, thread, "r2")
	if err != nil {
		return err
	}
	if second.Status != api.RunStatusSucceeded {
		p.addf("the run that woke the session ended %s", second.Status)
	}
	all, err := e.logOf(ctx, thread, "r2")
	if err != nil {
		return err
	}
	for i, ev := range all {
		if ev.Seq != int64(i+1) {
			p.addf("event %d of the log has seq %d", i+1, ev.Seq)
			break
		}
	}
	switch {
	case len(all) <= len(first):
		p.addf("the log has %d events after waking and had %d before", len(all), len(first))
	case all[len(first)].Type != agui.EventTypeRunStarted || all[len(first)].str("runId") != "r2":
		p.addf("after the first run's events comes %s of run %q, not the start of the next run", all[len(first)].Type, all[len(first)].str("runId"))
	}
	after, err := e.messages(ctx, thread)
	if err != nil {
		return err
	}
	if len(after.Messages) <= len(before.Messages) {
		p.addf("the session has %d messages after waking and had %d before", len(after.Messages), len(before.Messages))
	}
	return p.err()
}

// logOf reads a session's log from its start through the end of a run.
func (e *Env) logOf(ctx context.Context, thread, run string) ([]event, error) {
	path := "/v1/sessions/" + thread + "/events?afterSeq=0&compact=false"
	s, res, err := e.Open(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if res != nil {
		return nil, fmt.Errorf("GET %s answered %d %s", path, res.Status, res.ErrorCode())
	}
	defer s.Close()
	events, _, err := e.read(s, func(ev event) bool {
		return (ev.Type == agui.EventTypeRunFinished || ev.Type == agui.EventTypeRunError) && ev.str("runId") == run
	})
	return events, err
}
