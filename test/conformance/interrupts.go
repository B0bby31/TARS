package conformance

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

func init() {
	scripted := all(needsSessions, needsScripted, needsInterrupts)
	register(
		Check{Name: "interrupts/resume", Needs: scripted, Run: checkInterruptResume},
		Check{Name: "interrupts/abandon", Needs: scripted, Run: checkInterruptAbandon},
		Check{Name: "interrupts/close", Needs: scripted, Run: checkInterruptClose},
		Check{Name: "interrupts/inbox", Needs: all(needsSessions, needsInterrupts), Run: checkInterruptInbox},
	)
}

// asking is a script whose agent says something, asks for permission, keeps
// talking while it waits, and reports which way the answer went.
func asking() string {
	return script(
		fakeharness.Step{Say: "before "},
		fakeharness.Step{Permission: &fakeharness.PermissionStep{
			ToolCallID: "tc-ask", Title: "Merge pull request #42?", Kind: "execute", Input: json.RawMessage(`{"command":"merge"}`),
			Meanwhile: []fakeharness.Step{{SleepMs: 300}, {Say: "meanwhile "}},
			OnAllow:   []fakeharness.Step{{Say: "allowed"}},
			OnReject:  []fakeharness.Step{{Say: "rejected"}},
		}},
	)
}

// interruptsOf returns the interrupts of a stream's RUN_FINISHED.
func interruptsOf(events []event) ([]agui.Interrupt, error) {
	last := events[len(events)-1]
	if last.Type != agui.EventTypeRunFinished || last.outcome() != "interrupt" {
		return nil, fmt.Errorf("the run ended with %s (outcome %q), want RUN_FINISHED with outcome interrupt", last.Type, last.outcome())
	}
	var fin agui.RunFinishedEvent
	if err := json.Unmarshal(last.Raw, &fin); err != nil {
		return nil, err
	}
	if fin.Outcome == nil || len(fin.Outcome.Interrupts) == 0 {
		return nil, fmt.Errorf("the interrupt outcome lists no interrupts")
	}
	for _, in := range fin.Outcome.Interrupts {
		if in.ID == "" || in.Reason == "" {
			return nil, fmt.Errorf("interrupt %+v lacks an id or a reason", in)
		}
	}
	return fin.Outcome.Interrupts, nil
}

// interrupted starts a session whose first run stops at one interrupt.
func (e *Env) interrupted(ctx context.Context, thread string, session object) (agui.Interrupt, []event, error) {
	events, err := e.runStream(ctx, runInput(thread, "r1", []any{userMessage("u1", asking())}, session))
	if err != nil {
		return agui.Interrupt{}, events, err
	}
	list, err := interruptsOf(events)
	if err != nil {
		return agui.Interrupt{}, events, err
	}
	if len(list) != 1 {
		return agui.Interrupt{}, events, fmt.Errorf("the run stopped at %d interrupts, want 1", len(list))
	}
	return list[0], events, nil
}

// inbox reads GET /v1/interrupts for one session.
func (e *Env) inbox(ctx context.Context, thread string) (api.PendingInterruptList, error) {
	var list api.PendingInterruptList
	res, err := e.Get(ctx, "/v1/interrupts?sessionId="+thread)
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return list, err
	}
	return list, res.Decode(&list)
}

// resumeInput is the request of a run that answers interrupts.
func (e *Env) resumeInput(ctx context.Context, thread, run string, entries ...object) (object, error) {
	history, err := e.history(ctx, thread)
	if err != nil {
		return nil, err
	}
	body := runInput(thread, run, history, nil)
	resume := make([]any, len(entries))
	for i, entry := range entries {
		resume[i] = entry
	}
	body["resume"] = resume
	return body, nil
}

// fleetUntil reads the fleet feed until stop says so, returning the events
// of one session.
func (e *Env) fleetUntil(s *Stream, thread string, stop func(api.FleetEvent) bool) ([]api.FleetEvent, error) {
	var out []api.FleetEvent
	deadline := time.Now().Add(e.Patience)
	for {
		f, err := s.Next(time.Until(deadline))
		if err != nil {
			return out, fmt.Errorf("fleet feed: %w (saw %d events of the session)", err, len(out))
		}
		ev, err := e.fleetEvent(f)
		if err != nil {
			return out, err
		}
		if ev.SessionID != thread {
			continue
		}
		out = append(out, ev)
		if stop(ev) {
			return out, nil
		}
	}
}

// checkInterruptResume: a run that needs an answer ends with an interrupt
// and the session waits; any client can answer from the inbox and the
// session's history; the resuming run carries what happened meanwhile.
func checkInterruptResume(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("int")
	defer e.closeSession(ctx, thread)

	var sessions api.SessionList
	res, err := e.Get(ctx, "/v1/sessions?limit=1")
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return err
	}
	if err := res.Decode(&sessions); err != nil {
		return err
	}
	feed, res, err := e.Open(ctx, http.MethodGet, fmt.Sprintf("/v1/events?afterSeq=%d", sessions.FleetSeq), nil)
	if err != nil || res != nil {
		return fmt.Errorf("open fleet feed: %v %v", err, res)
	}
	defer feed.Close()

	in, first, err := e.interrupted(ctx, thread, nil)
	if err != nil {
		return err
	}
	if text(first) != "before " {
		p.addf("the interrupted run said %q, want what came before the question", text(first))
	}
	if in.ToolCallID != "tc-ask" || in.Message == "" || in.ResponseSchema == nil {
		p.addf("the interrupt does not describe its question: %+v", in)
	}
	s, err := e.sessionStatus(ctx, thread, api.SessionStatusAwaitingInterrupt)
	if err != nil {
		return err
	}
	if s.PendingInterruptCount != 1 || s.ActiveRunID != nil {
		p.addf("awaiting session has pendingInterruptCount %d and an activeRunId", s.PendingInterruptCount)
	}
	r, err := e.run(ctx, thread, "r1")
	if err != nil {
		return err
	}
	if r.Status != api.RunStatusInterrupted || r.Outcome == nil || r.Outcome.Type != "interrupt" || len(r.Outcome.Interrupts) != 1 {
		p.addf("the interrupted run is %s with outcome %+v", r.Status, r.Outcome)
	}

	// The inbox lists it, for this session and fleet-wide.
	list, err := e.inbox(ctx, thread)
	if err != nil {
		return err
	}
	if len(list.Items) != 1 || list.Items[0].Interrupt.ID != in.ID || list.Items[0].SessionID != thread || list.Items[0].RunID != "r1" {
		p.addf("the inbox of the session holds %+v", list.Items)
	}
	all, err := listAll(ctx, e, "/v1/interrupts", 50, func(res *Response) ([]api.PendingInterrupt, string, error) {
		var page api.PendingInterruptList
		err := res.Decode(&page)
		return page.Items, page.NextCursor, err
	})
	if err != nil {
		return err
	}
	found := false
	for _, item := range all {
		found = found || item.Interrupt.ID == in.ID
	}
	if !found {
		p.addf("the fleet-wide inbox does not hold interrupt %s", in.ID)
	}

	// What a waiting session refuses.
	res, err = e.Do(ctx, http.MethodPost, "/v1/sessions/"+thread+"/cancel", nil)
	if err := expectError(res, err, http.StatusConflict, api.CodeRunNotActive); err != nil {
		p.addf("cancel while awaiting an interrupt: %v", err)
	}
	history, err := e.history(ctx, thread, userMessage("u2", say("never mind")))
	if err != nil {
		return err
	}
	res, err = e.Do(ctx, http.MethodPost, "/v1/sessions", runInput(thread, "r-plain", history, nil))
	if err := expectInvalidInput(res, err); err != nil {
		p.addf("a run without resume while awaiting an interrupt: %v", err)
	}
	for what, entry := range map[string]object{
		"an unknown interrupt":               {"interruptId": "int-unknown", "status": "resolved", "payload": object{"optionId": "allow"}},
		"a payload outside the schema":       {"interruptId": in.ID, "status": "resolved", "payload": object{"optionId": "no-such-option"}},
		"a resolved entry without a payload": {"interruptId": in.ID, "status": "resolved"},
	} {
		body, err := e.resumeInput(ctx, thread, "r-bad", entry)
		if err != nil {
			return err
		}
		res, err = e.Do(ctx, http.MethodPost, "/v1/sessions", body)
		if err := expectInvalidInput(res, err); err != nil {
			p.addf("resume with %s: %v", what, err)
		}
	}
	if s, err := e.session(ctx, thread); err != nil {
		return err
	} else if s.Status != api.SessionStatusAwaitingInterrupt || s.PendingInterruptCount != 1 {
		p.addf("refused requests changed the session: %s, %d pending", s.Status, s.PendingInterruptCount)
	}

	// The answer comes from a client that holds nothing but the inbox entry
	// and the session's history.
	body, err := e.resumeInput(ctx, thread, "r2", object{"interruptId": in.ID, "status": "resolved", "payload": object{"optionId": "allow"}})
	if err != nil {
		return err
	}
	second, err := e.runStream(ctx, body)
	if err != nil {
		return fmt.Errorf("the resuming run: %w", err)
	}
	if last := second[len(second)-1]; last.Type != agui.EventTypeRunFinished || last.outcome() != "success" {
		p.addf("the resuming run ended with %s (outcome %q)", last.Type, last.outcome())
	}
	if text(second) != "meanwhile allowed" {
		p.addf("the resuming run said %q, want what the agent did while waiting and after the answer", text(second))
	}
	s, err = e.sessionStatus(ctx, thread, api.SessionStatusIdle)
	if err != nil {
		return err
	}
	if s.PendingInterruptCount != 0 {
		p.addf("pendingInterruptCount is %d after the answer", s.PendingInterruptCount)
	}
	if list, err := e.inbox(ctx, thread); err != nil {
		return err
	} else if len(list.Items) != 0 {
		p.addf("the inbox still holds %d interrupts after the answer", len(list.Items))
	}
	// Repeating the resuming request replays it; the interrupt is gone for
	// any other.
	if again, err := e.runStream(ctx, body); err != nil || text(again) != text(second) {
		p.addf("repeating the resuming request: %v, said %q", err, text(again))
	}
	body, err = e.resumeInput(ctx, thread, "r3", object{"interruptId": in.ID, "status": "cancelled"})
	if err != nil {
		return err
	}
	res, err = e.Do(ctx, http.MethodPost, "/v1/sessions", body)
	if err := expectInvalidInput(res, err); err != nil {
		p.addf("resume with nothing pending: %v", err)
	}

	// The fleet feed announced both ends of the interrupt.
	events, err := e.fleetUntil(feed, thread, func(ev api.FleetEvent) bool { return ev.Type == api.FleetInterruptResolved })
	if err != nil {
		return err
	}
	var created, awaiting bool
	for _, ev := range events {
		switch {
		case ev.Type == api.FleetInterruptCreated:
			created = ev.InterruptID == in.ID && ev.RunID == "r1" && ev.Reason == in.Reason
		case ev.Type == api.FleetSessionUpdated && ev.Status == string(api.SessionStatusAwaitingInterrupt):
			awaiting = ev.PendingInterruptCount != nil && *ev.PendingInterruptCount == 1
		}
	}
	resolved := events[len(events)-1]
	if !created || !awaiting {
		p.addf("the fleet feed lacks interrupt.created (%v) or session.updated awaiting_interrupt with one pending (%v)", created, awaiting)
	}
	if resolved.InterruptID != in.ID || resolved.Status != "resolved" || resolved.RunID != "r2" {
		p.addf("interrupt.resolved is %+v, want it resolved by run r2", resolved)
	}
	return p.err()
}

// checkInterruptAbandon: answering with "cancelled" abandons the question.
// The resuming run ends, cancelled, and the session goes on.
func checkInterruptAbandon(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("int")
	defer e.closeSession(ctx, thread)
	in, _, err := e.interrupted(ctx, thread, nil)
	if err != nil {
		return err
	}
	body, err := e.resumeInput(ctx, thread, "r2", object{"interruptId": in.ID, "status": "cancelled"})
	if err != nil {
		return err
	}
	events, err := e.runStream(ctx, body)
	if err != nil {
		return fmt.Errorf("the abandoning run: %w", err)
	}
	if last := events[len(events)-1]; last.Type != agui.EventTypeRunFinished || last.outcome() != "cancelled" {
		p.addf("the abandoning run ended with %s (outcome %q), want RUN_FINISHED cancelled", last.Type, last.outcome())
	}
	s, err := e.sessionStatus(ctx, thread, api.SessionStatusIdle)
	if err != nil {
		return err
	}
	if s.PendingInterruptCount != 0 {
		p.addf("pendingInterruptCount is %d after abandoning", s.PendingInterruptCount)
	}
	history, err := e.history(ctx, thread, userMessage("u2", say("carry on")))
	if err != nil {
		return err
	}
	if events, err := e.runStream(ctx, runInput(thread, "r3", history, nil)); err != nil {
		p.addf("a run after an abandoned interrupt: %v", err)
	} else if text(events) != "carry on" {
		p.addf("a run after an abandoned interrupt said %q", text(events))
	}
	return p.err()
}

// checkInterruptClose: a one-shot session stays alive while it awaits an
// interrupt, and closing a waiting session clears its interrupts.
func checkInterruptClose(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("int")
	defer e.closeSession(ctx, thread)

	var sessions api.SessionList
	res, err := e.Get(ctx, "/v1/sessions?limit=1")
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return err
	}
	if err := res.Decode(&sessions); err != nil {
		return err
	}
	feed, res, err := e.Open(ctx, http.MethodGet, fmt.Sprintf("/v1/events?afterSeq=%d", sessions.FleetSeq), nil)
	if err != nil || res != nil {
		return fmt.Errorf("open fleet feed: %v %v", err, res)
	}
	defer feed.Close()

	in, _, err := e.interrupted(ctx, thread, object{"lifecycle": object{"idleTtlSeconds": 0}})
	if err != nil {
		return err
	}
	time.Sleep(300 * time.Millisecond)
	if s, err := e.session(ctx, thread); err != nil {
		return err
	} else if s.Status != api.SessionStatusAwaitingInterrupt {
		p.addf("a one-shot session is %s while its interrupt is pending, want awaiting_interrupt", s.Status)
	}

	res, err = e.Do(ctx, http.MethodPost, "/v1/sessions/"+thread+"/close", nil)
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return fmt.Errorf("close: %w", err)
	}
	var closed api.Session
	if err := res.Decode(&closed); err != nil {
		return err
	}
	if closed.Status != api.SessionStatusClosed || closed.PendingInterruptCount != 0 {
		p.addf("the closed session is %s with %d pending interrupts", closed.Status, closed.PendingInterruptCount)
	}
	if list, err := e.inbox(ctx, thread); err != nil {
		return err
	} else if len(list.Items) != 0 {
		p.addf("the inbox holds %d interrupts of a closed session", len(list.Items))
	}
	events, err := e.fleetUntil(feed, thread, func(ev api.FleetEvent) bool {
		return ev.Type == api.FleetSessionUpdated && ev.Status == string(api.SessionStatusClosed)
	})
	if err != nil {
		return err
	}
	cleared := false
	for _, ev := range events {
		cleared = cleared || (ev.Type == api.FleetInterruptResolved && ev.InterruptID == in.ID && ev.Status == "cancelled")
	}
	if !cleared {
		p.addf("closing did not emit interrupt.resolved (cancelled) for %s", in.ID)
	}
	body, err := e.resumeInput(ctx, thread, "r2", object{"interruptId": in.ID, "status": "cancelled"})
	if err != nil {
		return err
	}
	res, err = e.Do(ctx, http.MethodPost, "/v1/sessions", body)
	if err := expectError(res, err, http.StatusConflict, api.CodeSessionClosed); err != nil {
		p.addf("resume on a closed session: %v", err)
	}
	return p.err()
}

// checkInterruptInbox: the inbox answers with a watermark, and with
// nothing for a session it does not know.
func checkInterruptInbox(ctx context.Context, e *Env) error {
	var p problems
	var list api.PendingInterruptList
	res, err := e.Get(ctx, "/v1/interrupts?limit=1")
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return err
	}
	if err := res.Decode(&list); err != nil {
		return err
	}
	if list.FleetSeq < 0 || len(list.Items) > 1 {
		p.addf("limit=1 returned %d items with fleetSeq %d", len(list.Items), list.FleetSeq)
	}
	if list, err := e.inbox(ctx, newID("nobody")); err != nil {
		p.add(err)
	} else if len(list.Items) != 0 {
		p.addf("the inbox of an unknown session holds %d interrupts", len(list.Items))
	}
	return p.err()
}
