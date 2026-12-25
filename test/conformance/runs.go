package conformance

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"

	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

func init() {
	scripted := all(needsSessions, needsScripted)
	register(
		Check{Name: "runs/sse-binding", Needs: scripted, Run: checkSSEBinding},
		Check{Name: "runs/json-binding", Needs: scripted, Run: checkJSONBinding},
		Check{Name: "runs/multi-turn", Needs: scripted, Run: checkMultiTurn},
		Check{Name: "runs/idempotency", Needs: scripted, Run: checkIdempotency},
		Check{Name: "runs/messages-while-running", Needs: scripted, Run: checkMessagesWhileRunning},
		Check{Name: "runs/unknown-members", Needs: scripted, Run: checkUnknownMembers},
		Check{Name: "runs/accept", Needs: scripted, Run: checkAccept},
		Check{Name: "runs/cancel", Needs: scripted, Run: checkCancel},
		Check{Name: "runs/failure", Needs: scripted, Run: checkRunFailure},
		Check{Name: "sessions/close", Needs: scripted, Run: checkClose},
		Check{Name: "sessions/options", Needs: needsSessions, Run: checkSessionOptions},
		Check{Name: "sessions/list", Needs: scripted, Run: checkSessionList},
		Check{Name: "sessions/workspace", Needs: all(needsSessions, needsScripted, needsWorkspaces), Run: checkSessionWorkspace},
	)
}

func checkSSEBinding(ctx context.Context, e *Env) error {
	var p problems
	thread, run := newID("sse"), newID("run")
	defer e.closeSession(ctx, thread)
	events, err := e.runStream(ctx, runInput(thread, run, []any{userMessage("u1", script(
		fakeharness.Step{Think: "considering"},
		fakeharness.Step{Say: "hello from the agent", Chunks: 4},
		fakeharness.Step{Tool: &fakeharness.ToolStep{ID: "call-1", Title: "read_file", Output: "contents"}},
		fakeharness.Step{Say: "done"},
	))}, nil))
	if err != nil {
		return fmt.Errorf("%w (events: %v)", err, types(events))
	}
	first, last := events[0], events[len(events)-1]
	if first.Type != agui.EventTypeRunStarted {
		p.addf("the first event is %s, want RUN_STARTED", first.Type)
	}
	if first.str("threadId") != thread || first.str("runId") != run {
		p.addf("RUN_STARTED names thread %q run %q, want %q %q", first.str("threadId"), first.str("runId"), thread, run)
	}
	if _, has := first.Fields["input"]; has {
		p.addf("RUN_STARTED on the POST response should omit input")
	}
	if last.Type != agui.EventTypeRunFinished || (last.outcome() != "" && last.outcome() != "success") {
		p.addf("the last event is %s with outcome %q, want RUN_FINISHED with success", last.Type, last.outcome())
	}
	if got := text(events); got != "hello from the agentdone" {
		p.addf("the text deltas join to %q", got)
	}
	for _, typ := range []agui.EventType{agui.EventTypeReasoningMessageContent, agui.EventTypeToolCallStart, agui.EventTypeToolCallResult} {
		if _, ok := find(events, typ); !ok {
			p.addf("no %s event in %v", typ, types(events))
		}
	}

	r, err := e.run(ctx, thread, run)
	if err != nil {
		return err
	}
	if r.Status != api.RunStatusSucceeded || r.StartSeq == nil || *r.StartSeq != first.Seq || r.Outcome == nil || r.Outcome.Type != "success" || r.Error != nil || r.FinishedAt == nil {
		p.addf("the finished run is %+v; want succeeded, startSeq %d, outcome success, no error, finishedAt set", r, first.Seq)
	}
	return p.err()
}

func checkJSONBinding(ctx context.Context, e *Env) error {
	var p problems
	thread, run := newID("json"), newID("run")
	defer e.closeSession(ctx, thread)
	accepted, err := e.submit(ctx, runInput(thread, run, []any{userMessage("u1", say("an answer"))}, nil))
	if err != nil {
		return err
	}
	if accepted.Session.SessionID != thread || accepted.Run.RunID != run || accepted.Run.SessionID != thread {
		p.addf("202 names session %q run %q", accepted.Session.SessionID, accepted.Run.RunID)
	}
	finished, err := e.runDone(ctx, thread, run)
	if err != nil {
		return err
	}
	if finished.Status != api.RunStatusSucceeded {
		p.addf("run status is %s, want succeeded", finished.Status)
	}

	// Any viewer sees the prompt: GET /events echoes the input.
	s, res, err := e.Open(ctx, http.MethodGet, "/v1/sessions/"+thread+"/events", nil)
	if err != nil || res != nil {
		return fmt.Errorf("open events: %v %v", err, res)
	}
	defer s.Close()
	for _, header := range [][2]string{{"Cache-Control", "no-cache"}, {"X-Accel-Buffering", "no"}} {
		if got := s.Header.Get(header[0]); got != header[1] {
			p.addf("%s is %q, want %q", header[0], got, header[1])
		}
	}
	events, _, err := e.read(s, event.terminal)
	if err != nil {
		return err
	}
	p.add(wellOrdered(events))
	input, _ := events[0].Fields["input"].(object)
	echoed, _ := input["messages"].([]any)
	if len(echoed) != 1 || echoed[0].(object)["id"] != "u1" {
		p.addf("RUN_STARTED.input.messages on GET /events is %v, want the message the run introduced", input["messages"])
	}
	if events[0].Seq != 1 {
		p.addf("the session's first event has seq %d, want 1", events[0].Seq)
	}

	snapshot, err := e.messages(ctx, thread)
	if err != nil {
		return err
	}
	if snapshot.LatestRunID == nil || *snapshot.LatestRunID != run || snapshot.Seq != events[len(events)-1].Seq {
		p.addf("messages snapshot has latestRunId %v seq %d, want %q and the terminal seq %d", snapshot.LatestRunID, snapshot.Seq, run, events[len(events)-1].Seq)
	}
	if len(snapshot.Messages) != 2 || snapshot.Messages[0].ID != "u1" || snapshot.Messages[1].Role != "assistant" {
		p.addf("messages snapshot is %+v, want the user message then the assistant's", snapshot.Messages)
	} else if got, _ := agui.TextOf(snapshot.Messages[1].Content); got != "an answer" {
		p.addf("the assistant message reads %q", got)
	}

	sess, err := e.session(ctx, thread)
	if err != nil {
		return err
	}
	if sess.ActiveRunID != nil || sess.LatestRunID == nil || *sess.LatestRunID != run || sess.StartedAt == nil {
		p.addf("session after the run: activeRunId %v latestRunId %v startedAt %v", sess.ActiveRunID, sess.LatestRunID, sess.StartedAt)
	}
	return p.err()
}

func checkMultiTurn(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("turns")
	defer e.closeSession(ctx, thread)
	if _, err := e.runStream(ctx, runInput(thread, "r1", []any{userMessage("u1", say("first answer"))}, nil)); err != nil {
		return err
	}
	if _, err := e.sessionStatus(ctx, thread, api.SessionStatusIdle); err != nil {
		return err
	}
	history, err := e.history(ctx, thread, userMessage("u2", script(
		fakeharness.Step{Tool: &fakeharness.ToolStep{ID: "call-a", Title: "list", Output: "a b"}},
		fakeharness.Step{Say: "second answer"})))
	if err != nil {
		return err
	}
	events, err := e.runStream(ctx, runInput(thread, "r2", history, nil))
	if err != nil {
		return fmt.Errorf("second turn: %w", err)
	}
	if got := text(events); got != "second answer" {
		p.addf("second turn answered %q", got)
	}

	// The request must repeat the history by id and order.
	full, err := e.history(ctx, thread)
	if err != nil {
		return err
	}
	if len(full) < 4 {
		return fmt.Errorf("history after two turns has %d messages", len(full))
	}
	mismatch := func(what string, messages []any) {
		res, err := e.Do(ctx, http.MethodPost, "/v1/sessions", runInput(thread, newID("run"), messages, nil))
		if err := expectError(res, err, http.StatusConflict, api.CodeHistoryMismatch); err != nil {
			p.addf("%s: %v", what, err)
		}
	}
	next := userMessage("u3", "more")
	mismatch("history without its first message", append(append([]any{}, full[1:]...), next))
	mismatch("history in another order", append([]any{full[1], full[0]}, append(append([]any{}, full[2:]...), next)...))
	mismatch("only the new message", []any{next})
	mismatch("history cut short", append(append([]any{}, full[:len(full)-1]...), next))

	res, err := e.Do(ctx, http.MethodPost, "/v1/sessions", runInput(thread, newID("run"), full, nil))
	if err := expectInvalidInput(res, err); err != nil {
		p.addf("a run that adds no message: %v", err)
	}

	// Activity messages are not history; a client may or may not strip them.
	withActivity := append(append([]any{}, full...), object{"id": "act-1", "role": "activity", "activityType": "plan", "content": object{}}, next)
	if _, err := e.runStream(ctx, runInput(thread, "r3", withActivity, nil)); err != nil {
		p.addf("third turn: %v", err)
	}
	var runs api.RunList
	res, err = e.Get(ctx, "/v1/sessions/"+thread+"/runs")
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return err
	}
	if err := res.Decode(&runs); err != nil {
		return err
	}
	var order []string
	for _, r := range runs.Items {
		order = append(order, r.RunID)
	}
	if !reflect.DeepEqual(order, []string{"r1", "r2", "r3"}) {
		p.addf("runs are listed as %v, want oldest first", order)
	}
	return p.err()
}

func checkIdempotency(ctx context.Context, e *Env) error {
	var p problems
	thread, key := newID("idem"), newID("key")
	defer e.closeSession(ctx, thread)
	body := runInput(thread, "r1", []any{userMessage("u1", say("once"))}, nil)
	first, err := e.submit(ctx, body, WithHeader("Idempotency-Key", key))
	if err != nil {
		return err
	}
	again, err := e.submit(ctx, body, WithHeader("Idempotency-Key", key))
	if err != nil {
		return fmt.Errorf("replay with the same key and body: %w", err)
	}
	if again.Run.RunID != first.Run.RunID || again.Session.SessionID != first.Session.SessionID {
		p.addf("replay returned run %q, want %q", again.Run.RunID, first.Run.RunID)
	}
	other := runInput(thread, "r1", []any{userMessage("u1", say("twice"))}, nil)
	res, err := e.Do(ctx, http.MethodPost, "/v1/sessions", other, WithHeader("Idempotency-Key", key))
	if err := expectError(res, err, http.StatusConflict, api.CodeIdempotencyConflict); err != nil {
		p.addf("the key with another body: %v", err)
	}
	res, err = e.Do(ctx, http.MethodPost, "/v1/sessions", runInput(newID("idem"), "r1", []any{userMessage("u1", say("once"))}, nil), WithHeader("Idempotency-Key", key))
	if err := expectError(res, err, http.StatusConflict, api.CodeIdempotencyConflict); err != nil {
		p.addf("the key with another thread: %v", err)
	}

	// The same threadId, runId and body is a replay even without a key.
	if _, err := e.runDone(ctx, thread, "r1"); err != nil {
		return err
	}
	bare, err := e.submit(ctx, body)
	if err != nil {
		p.addf("replay by runId: %v", err)
	} else if bare.Run.RunID != "r1" || bare.Run.Status != api.RunStatusSucceeded {
		p.addf("replay by runId returned run %q in %s", bare.Run.RunID, bare.Run.Status)
	}
	res, err = e.Do(ctx, http.MethodPost, "/v1/sessions", other)
	if err := expectError(res, err, http.StatusConflict, api.CodeRunIDConflict); err != nil {
		p.addf("the runId with another body: %v", err)
	}

	// Over SSE a replay attaches to the run and replays it from RUN_STARTED.
	events, err := e.runStream(ctx, body, WithHeader("Idempotency-Key", key))
	if err != nil {
		p.addf("replay over SSE: %v", err)
	} else if events[0].Type != agui.EventTypeRunStarted || events[0].str("runId") != "r1" || text(events) != "once" {
		p.addf("replay over SSE carried %v", types(events))
	}
	var runs api.RunList
	res, err = e.Get(ctx, "/v1/sessions/"+thread+"/runs")
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return err
	}
	if err := res.Decode(&runs); err != nil {
		return err
	}
	if len(runs.Items) != 1 {
		p.addf("the session has %d runs after replays, want 1", len(runs.Items))
	}
	return p.err()
}

// hanging starts a run that opens a tool call and a message, then waits to
// be cancelled. It returns the open POST stream.
func (e *Env) hanging(ctx context.Context, thread, run string, session object) (*Stream, error) {
	body := runInput(thread, run, []any{userMessage("u1", script(
		fakeharness.Step{Tool: &fakeharness.ToolStep{ID: "call-open", Title: "slow_tool", Open: true}},
		fakeharness.Step{Say: "working on it"},
		fakeharness.Step{Hang: true},
	))}, session)
	s, res, err := e.Open(ctx, http.MethodPost, "/v1/sessions", body)
	if err != nil {
		return nil, err
	}
	if res != nil {
		return nil, fmt.Errorf("POST /v1/sessions answered %d %s", res.Status, res.ErrorCode())
	}
	return s, nil
}

func checkCancel(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("cancel")
	defer e.closeSession(ctx, thread)
	cancelPath := "/v1/sessions/" + thread + "/cancel"
	s, err := e.hanging(ctx, thread, "r1", nil)
	if err != nil {
		return err
	}
	defer s.Close()
	before, _, err := e.read(s, func(ev event) bool { return ev.Type == agui.EventTypeTextMessageContent })
	if err != nil {
		return fmt.Errorf("waiting for the run to produce output: %w (%v)", err, types(before))
	}

	res, err := e.Do(ctx, http.MethodPost, "/v1/sessions", runInput(thread, "r2", []any{userMessage("u1", "x"), userMessage("u2", "y")}, nil))
	if err := expectError(res, err, http.StatusConflict, api.CodeRunAlreadyActive); err != nil {
		p.addf("a second run while one is active: %v", err)
	}
	res, err = e.Do(ctx, http.MethodPost, cancelPath, object{"runId": "some-other-run"})
	if err := expectError(res, err, http.StatusConflict, api.CodeRunNotActive); err != nil {
		p.addf("cancel naming a run that is not active: %v", err)
	}

	res, err = e.Do(ctx, http.MethodPost, cancelPath, object{"runId": "r1"})
	if err := expectStatus(res, err, http.StatusAccepted); err != nil {
		return fmt.Errorf("cancel: %w", err)
	}
	var accepted api.SessionAndRun
	if err := res.Decode(&accepted); err != nil {
		return err
	}
	if accepted.Run.RunID != "r1" || accepted.Session.SessionID != thread {
		p.addf("cancel answered with run %q of session %q", accepted.Run.RunID, accepted.Session.SessionID)
	}
	after, ended, err := e.read(s, nil)
	if err != nil {
		return err
	}
	events := append(before, after...)
	p.add(wellOrdered(events))
	last := events[len(events)-1]
	if !ended || last.Type != agui.EventTypeRunFinished || last.outcome() != "cancelled" {
		p.addf("the cancelled run's stream ended with %s (outcome %q, closed %v), want RUN_FINISHED cancelled", last.Type, last.outcome(), ended)
	}
	r, err := e.runDone(ctx, thread, "r1")
	if err != nil {
		return err
	}
	if r.Status != api.RunStatusCancelled || r.Outcome == nil || r.Outcome.Type != "cancelled" {
		p.addf("the cancelled run is %s with outcome %+v", r.Status, r.Outcome)
	}

	// Cancelling does not close the session.
	if _, err := e.sessionStatus(ctx, thread, api.SessionStatusIdle); err != nil {
		p.add(err)
	}
	res, err = e.Do(ctx, http.MethodPost, cancelPath, nil)
	if err := expectError(res, err, http.StatusConflict, api.CodeRunNotActive); err != nil {
		p.addf("cancel with no active run: %v", err)
	}
	history, err := e.history(ctx, thread, userMessage("u2", say("still here")))
	if err != nil {
		return err
	}
	if events, err := e.runStream(ctx, runInput(thread, "r2", history, nil)); err != nil {
		p.addf("a run after a cancelled one: %v", err)
	} else if text(events) != "still here" {
		p.addf("a run after a cancelled one answered %q", text(events))
	}
	return p.err()
}

func checkRunFailure(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("fail")
	defer e.closeSession(ctx, thread)
	events, err := e.runStream(ctx, runInput(thread, "r1", []any{userMessage("u1", script(
		fakeharness.Step{Say: "about to fail"},
		fakeharness.Step{Fail: &fakeharness.RPCError{Code: -32000, Message: "the model is unavailable"}},
	))}, nil))
	if err != nil {
		return err
	}
	last := events[len(events)-1]
	if last.Type != agui.EventTypeRunError || last.str("message") == "" {
		p.addf("a failed turn ended with %s", last.Type)
	}
	r, err := e.run(ctx, thread, "r1")
	if err != nil {
		return err
	}
	if r.Status != api.RunStatusFailed || r.Error == nil || r.Error.Message == "" || r.Outcome != nil {
		p.addf("the failed run is %s with error %+v outcome %+v", r.Status, r.Error, r.Outcome)
	}
	return p.err()
}

func checkClose(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("close")
	closePath := "/v1/sessions/" + thread + "/close"
	s, err := e.hanging(ctx, thread, "r1", nil)
	if err != nil {
		return err
	}
	defer s.Close()
	before, _, err := e.read(s, func(ev event) bool { return ev.Type == agui.EventTypeTextMessageContent })
	if err != nil {
		return err
	}
	res, err := e.Do(ctx, http.MethodPost, closePath, nil)
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return err
	}
	var closed api.Session
	if err := res.Decode(&closed); err != nil {
		return err
	}
	if closed.Status != api.SessionStatusClosed || closed.ClosedAt == nil || closed.ActiveRunID != nil {
		p.addf("the closed session is %s, closedAt %v, activeRunId %v", closed.Status, closed.ClosedAt, closed.ActiveRunID)
	}
	after, ended, err := e.read(s, nil)
	if err != nil {
		return err
	}
	events := append(before, after...)
	p.add(wellOrdered(events))
	if last := events[len(events)-1]; !ended || last.Type != agui.EventTypeRunFinished || last.outcome() != "cancelled" {
		p.addf("closing ended the active run's stream with %s (outcome %q)", last.Type, last.outcome())
	}

	res, err = e.Do(ctx, http.MethodPost, closePath, nil)
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		p.addf("closing a closed session: %v", err)
	} else {
		var again api.Session
		_ = res.Decode(&again)
		if again.Status != api.SessionStatusClosed || !reflect.DeepEqual(again.ClosedAt, closed.ClosedAt) {
			p.addf("closing a closed session changed it: %+v", again)
		}
	}
	res, err = e.Do(ctx, http.MethodPost, "/v1/sessions", runInput(thread, "r2", []any{userMessage("u1", "x"), userMessage("u2", "y")}, nil))
	if err := expectError(res, err, http.StatusConflict, api.CodeSessionClosed); err != nil {
		p.addf("a run on a closed session: %v", err)
	}
	res, err = e.Do(ctx, http.MethodPost, "/v1/sessions/"+thread+"/cancel", nil)
	if err := expectError(res, err, http.StatusConflict, api.CodeSessionClosed); err != nil {
		p.addf("cancel on a closed session: %v", err)
	}
	return p.err()
}

func checkSessionOptions(ctx context.Context, e *Env) error {
	var p problems
	message := []any{userMessage("u1", "hello")}
	post := func(body any) (*Response, error) { return e.Do(ctx, http.MethodPost, "/v1/sessions", body) }

	res, err := post(runInput(newID("opt"), "r1", message, object{"profile": "conformance-no-such-profile"}))
	if err := expectInvalidInput(res, err); err != nil {
		p.addf("an unknown profile: %v", err)
	}
	profiles, err := listAll(ctx, e, "/v1/profiles", 50, decodeProfiles)
	if err != nil {
		return err
	}
	for _, profile := range profiles {
		if !profile.Runnable {
			res, err := post(runInput(newID("opt"), "r1", message, object{"profile": profile.Name}))
			if err := expectError(res, err, http.StatusUnprocessableEntity, api.CodeProfileNotRunnable); err != nil {
				p.addf("profile %q, which is not runnable: %v", profile.Name, err)
			}
			break
		}
	}
	for what, lifecycle := range map[string]object{
		"a negative idleTtlSeconds": {"idleTtlSeconds": -1},
		"a zero runTimeoutSeconds":  {"runTimeoutSeconds": 0},
		"an unknown onIdle":         {"onIdle": "sleep"},
		"a zero maxLifetimeSeconds": {"maxLifetimeSeconds": 0},
	} {
		res, err := post(runInput(newID("opt"), "r1", message, object{"lifecycle": lifecycle}))
		if err := expectInvalidInput(res, err); err != nil {
			p.addf("%s: %v", what, err)
		}
	}
	unsupported := func(what string, body object) {
		res, err := post(body)
		if err := expectError(res, err, http.StatusNotImplemented, api.CodeCapabilityUnsupported); err != nil {
			p.addf("%s while the capability is off: %v", what, err)
		}
	}
	if !e.Caps.Capabilities.Hibernation {
		unsupported("onIdle hibernate", runInput(newID("opt"), "r1", message, object{"lifecycle": object{"onIdle": "hibernate"}}))
	}
	if !e.Caps.Capabilities.Workspaces {
		unsupported("a workspace", runInput(newID("opt"), "r1", message, object{"workspace": object{"workspaceId": "ws"}}))
	}
	if !e.Caps.Capabilities.Interrupts {
		body := runInput(newID("opt"), "r1", message, nil)
		body["resume"] = []any{object{"interruptId": "int-1", "status": "cancelled"}}
		unsupported("resume", body)
	}
	if !e.Scripted {
		return p.err()
	}

	// Options are fixed at creation: repeating them is fine, changing is not.
	thread := newID("opt")
	defer e.closeSession(ctx, thread)
	options := object{"profile": "default", "lifecycle": object{"idleTtlSeconds": 60, "runTimeoutSeconds": 30}}
	if _, err := e.runStream(ctx, runInput(thread, "r1", []any{userMessage("u1", say("one"))}, options)); err != nil {
		return err
	}
	sess, err := e.sessionStatus(ctx, thread, api.SessionStatusIdle)
	if err != nil {
		return err
	}
	if sess.Lifecycle.IdleTTLSeconds != 60 || sess.Lifecycle.RunTimeoutSeconds != 30 || sess.Profile != "default" || sess.ExpiresAt == nil {
		p.addf("session options were not applied: %+v profile %q expiresAt %v", sess.Lifecycle, sess.Profile, sess.ExpiresAt)
	}
	history, err := e.history(ctx, thread, userMessage("u2", say("two")))
	if err != nil {
		return err
	}
	res, err = post(runInput(thread, "r2", history, object{"lifecycle": object{"idleTtlSeconds": 61}}))
	if err := expectInvalidInput(res, err); err != nil {
		p.addf("a changed lifecycle on an existing session: %v", err)
	}
	if _, err := e.runStream(ctx, runInput(thread, "r2", history, options)); err != nil {
		p.addf("repeating the original options: %v", err)
	}
	return p.err()
}

func decodeProfiles(res *Response) ([]api.Profile, string, error) {
	var list api.ProfileList
	err := res.Decode(&list)
	return list.Items, list.NextCursor, err
}

func decodeSessions(res *Response) ([]api.Session, string, error) {
	var list api.SessionList
	err := res.Decode(&list)
	return list.Items, list.NextCursor, err
}

func checkSessionList(ctx context.Context, e *Env) error {
	var p problems
	var threads []string
	for i := 0; i < 3; i++ {
		thread := newID("list")
		threads = append(threads, thread)
		defer e.closeSession(ctx, thread)
		if _, err := e.runStream(ctx, runInput(thread, "r1", []any{userMessage("u1", say("hi"))}, nil)); err != nil {
			return err
		}
	}
	decode := func(res *Response) ([]api.Session, string, error) {
		var list api.SessionList
		err := res.Decode(&list)
		return list.Items, list.NextCursor, err
	}
	position := func(items []api.Session) map[string]int {
		at := map[string]int{}
		for i, s := range items {
			if _, dup := at[s.SessionID]; dup {
				p.addf("session %q is listed twice", s.SessionID)
			}
			at[s.SessionID] = i
		}
		return at
	}
	sessions, err := listAll(ctx, e, "/v1/sessions?profile=default", 2, decode)
	if err != nil {
		return err
	}
	at := position(sessions)
	for i, thread := range threads {
		if _, ok := at[thread]; !ok {
			p.addf("session %q is missing from the list", thread)
		} else if i > 0 && at[thread] > at[threads[i-1]] {
			p.addf("sessions are not listed newest first")
		}
	}
	for i := 1; i < len(sessions); i++ {
		if sessions[i].CreatedAt > sessions[i-1].CreatedAt {
			p.addf("sessions are not ordered by createdAt descending at index %d", i)
			break
		}
	}

	if err := e.eventually(ctx, "the first session to be idle", func() (bool, error) {
		s, err := e.session(ctx, threads[0])
		return s.Status == api.SessionStatusIdle, err
	}); err != nil {
		return err
	}
	e.closeSession(ctx, threads[1])
	closed, err := listAll(ctx, e, "/v1/sessions?status=closed,error", 100, decode)
	if err != nil {
		return err
	}
	at = position(closed)
	if _, ok := at[threads[1]]; !ok {
		p.addf("the closed session is missing from ?status=closed,error")
	}
	if _, ok := at[threads[0]]; ok {
		p.addf("an idle session is listed under ?status=closed,error")
	}
	for _, s := range closed {
		if s.Status != api.SessionStatusClosed && s.Status != api.SessionStatusError {
			p.addf("?status=closed,error lists session %q in %s", s.SessionID, s.Status)
			break
		}
	}
	none, err := listAll(ctx, e, "/v1/sessions?profile=conformance-no-such-profile", 10, decode)
	if err != nil {
		return err
	}
	if len(none) != 0 {
		p.addf("?profile= with an unknown profile lists %d sessions", len(none))
	}
	return p.err()
}

// checkSessionWorkspace: a session created on a workspace records it, with
// the ref and branch it works on; the workspace cannot change afterwards,
// and the list can be filtered by it.
func checkSessionWorkspace(ctx context.Context, e *Env) error {
	var p problems
	var list api.WorkspaceList
	res, err := e.Get(ctx, "/v1/workspaces")
	if err != nil {
		return err
	}
	if err := res.Decode(&list); err != nil {
		return err
	}
	if len(list.Items) == 0 {
		return skipf("the backend lists no workspaces")
	}
	ws := list.Items[0]
	post := func(body any) (*Response, error) { return e.Do(ctx, http.MethodPost, "/v1/sessions", body) }

	res, err = post(runInput(newID("ws"), "r1", []any{userMessage("m1", say("hi"))}, object{"workspace": object{"workspaceId": "no-such-workspace"}}))
	if err := expectInvalidInput(res, err); err != nil {
		p.addf("an unknown workspace: %v", err)
	}
	res, err = post(runInput(newID("ws"), "r1", []any{userMessage("m1", say("hi"))}, object{"workspace": object{"workspaceId": ws.WorkspaceID, "ref": "bad ref; rm -rf"}}))
	if err := expectInvalidInput(res, err); err != nil {
		p.addf("an unusable ref: %v", err)
	}

	id := newID("ws")
	options := object{"workspace": object{"workspaceId": ws.WorkspaceID, "ref": "release-1", "branchPrefix": "conf/"}}
	created, err := e.submit(ctx, runInput(id, "r1", []any{userMessage("m1", say("hi"))}, options))
	if err != nil {
		return err
	}
	defer e.closeSession(ctx, id)
	got := created.Session.Workspace
	switch {
	case got == nil:
		p.addf("the session has no workspace")
	case got.WorkspaceID != ws.WorkspaceID || got.Location != ws.Location || got.Ref != "release-1" || got.BranchPrefix != "conf/":
		p.addf("the session's workspace is %+v", *got)
	case !strings.HasPrefix(got.BranchName, "conf/") || len(got.BranchName) <= len("conf/"):
		p.addf("branchName %q does not start with the branch prefix", got.BranchName)
	}
	if _, err := e.runDone(ctx, id, "r1"); err != nil {
		return err
	}
	history, err := e.history(ctx, id, userMessage("m2", say("again")))
	if err != nil {
		return err
	}
	res, err = post(runInput(id, "r2", history, object{"workspace": object{"workspaceId": ws.WorkspaceID, "ref": "another"}}))
	if err := expectInvalidInput(res, err); err != nil {
		p.addf("a changed workspace ref on an existing session: %v", err)
	}
	// Repeating the original options is allowed.
	if _, err := e.submit(ctx, runInput(id, "r2", history, options)); err != nil {
		p.addf("repeating the original workspace options: %v", err)
	}

	sessions, err := listAll(ctx, e, "/v1/sessions?workspaceId="+ws.WorkspaceID, 50, decodeSessions)
	if err != nil {
		return err
	}
	found := false
	for _, s := range sessions {
		found = found || s.SessionID == id
		if s.Workspace == nil || s.Workspace.WorkspaceID != ws.WorkspaceID {
			p.addf("?workspaceId=%s returned session %q of another workspace", ws.WorkspaceID, s.SessionID)
		}
	}
	if !found {
		p.addf("?workspaceId=%s did not return the session created on it", ws.WorkspaceID)
	}
	return p.err()
}

// checkMessagesWhileRunning: while a run is running, GET /messages is the
// conversation just before its RUN_STARTED, and reading the events from the
// snapshot's seq begins at that event (api-spec.md §4.2).
func checkMessagesWhileRunning(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("boundary")
	defer e.closeSession(ctx, thread)
	if _, err := e.runStream(ctx, runInput(thread, "r1", []any{userMessage("u1", say("first answer"))}, nil)); err != nil {
		return err
	}
	if _, err := e.sessionStatus(ctx, thread, api.SessionStatusIdle); err != nil {
		return err
	}
	before, err := e.messages(ctx, thread)
	if err != nil {
		return err
	}
	history, err := e.history(ctx, thread, userMessage("u2", script(fakeharness.Step{Say: "half an answer"}, fakeharness.Step{Hang: true})))
	if err != nil {
		return err
	}
	if _, err := e.submit(ctx, runInput(thread, "r2", history, nil)); err != nil {
		return err
	}
	// The run has started and said something, so that the conversation as
	// stored is ahead of the snapshot.
	var active api.Run
	err = e.eventually(ctx, "the second run to start", func() (bool, error) {
		active, err = e.run(ctx, thread, "r2")
		return active.Status == api.RunStatusRunning && active.StartSeq != nil, err
	})
	if err != nil {
		return err
	}
	if _, err := e.log(ctx, thread, fmt.Sprintf("afterSeq=%d", *active.StartSeq), *active.StartSeq+2); err != nil {
		return fmt.Errorf("the running run's output: %w", err)
	}
	during, err := e.messages(ctx, thread)
	if err != nil {
		return err
	}
	if during.Seq != *active.StartSeq-1 {
		p.addf("while r2 runs the snapshot's seq is %d, want activeRun.startSeq - 1 = %d", during.Seq, *active.StartSeq-1)
	}
	if during.LatestRunID == nil || *during.LatestRunID != "r1" {
		p.addf("while r2 runs the snapshot's latestRunId is %v, want r1", during.LatestRunID)
	}
	if len(during.Messages) != len(before.Messages) {
		p.addf("while r2 runs the snapshot has %d messages, want the %d from before its RUN_STARTED", len(during.Messages), len(before.Messages))
	}
	events, err := e.log(ctx, thread, fmt.Sprintf("afterSeq=%d", during.Seq), during.Seq+1)
	if err != nil {
		return err
	}
	if len(events) == 0 || events[0].Type != agui.EventTypeRunStarted || events[0].str("runId") != "r2" {
		p.addf("the events after the snapshot's seq begin with %v, want r2's RUN_STARTED", types(events))
	}

	res, err := e.Do(ctx, http.MethodPost, "/v1/sessions/"+thread+"/cancel", nil)
	if err := expectStatus(res, err, http.StatusAccepted); err != nil {
		return err
	}
	finished, err := e.runDone(ctx, thread, "r2")
	if err != nil {
		return err
	}
	after, err := e.messages(ctx, thread)
	if err != nil {
		return err
	}
	if after.LatestRunID == nil || *after.LatestRunID != "r2" || after.Seq <= during.Seq || len(after.Messages) <= len(during.Messages) {
		p.addf("after r2 (%s) the snapshot has latestRunId %v, seq %d and %d messages", finished.Status, after.LatestRunID, after.Seq, len(after.Messages))
	}
	return p.err()
}

// checkUnknownMembers: members AG-UI does not define are dropped and the run
// goes ahead; they are not echoed to those who watch (api-spec.md §4.2).
func checkUnknownMembers(ctx context.Context, e *Env) error {
	var p problems
	thread, run := newID("unknown"), newID("run")
	defer e.closeSession(ctx, thread)
	body := runInput(thread, run, []any{object{"id": "u1", "role": "user", "content": say("fine"), "madeUpOnTheMessage": true}}, nil)
	body["madeUpAtTheTop"] = object{"anything": []any{1, nil}}
	body["tools"] = []any{object{"name": "t", "description": "d", "parameters": object{}, "madeUpOnTheTool": 1}}
	accepted, err := e.submit(ctx, body)
	if err != nil {
		return fmt.Errorf("a request with unknown members: %w", err)
	}
	if accepted.Run.RunID != run {
		p.addf("the run accepted is %q", accepted.Run.RunID)
	}
	finished, err := e.runDone(ctx, thread, run)
	if err != nil {
		return err
	}
	if finished.Status != api.RunStatusSucceeded {
		p.addf("the run ended %s", finished.Status)
	}
	events, err := e.log(ctx, thread, "compact=false", 1)
	if err != nil {
		return err
	}
	if len(events) == 0 || events[0].Type != agui.EventTypeRunStarted {
		return fmt.Errorf("the log begins with %v", types(events))
	}
	if raw := string(events[0].Raw); strings.Contains(raw, "madeUp") {
		p.addf("RUN_STARTED.input echoes unknown members: %s", truncate(events[0].Raw))
	}
	snapshot, err := e.messages(ctx, thread)
	if err != nil {
		return err
	}
	if raw, _ := json.Marshal(snapshot); strings.Contains(string(raw), "madeUp") {
		p.addf("the conversation keeps unknown members: %s", truncate(raw))
	}
	// The same request again is the same request.
	again, err := e.submit(ctx, body)
	if err != nil || again.Run.RunID != run {
		p.addf("replaying the request with its unknown members: %v", err)
	}
	return p.err()
}

// checkAccept: the POST streams only for a client that asks for a stream
// and does not rather have JSON; a type weighted q=0 is one it refuses
// (api-spec.md §4.2, RFC 9110 §12.5.1).
func checkAccept(ctx context.Context, e *Env) error {
	var p problems
	for _, c := range []struct {
		accept string
		stream bool
	}{
		{"text/event-stream", true},
		{"text/event-stream, application/json;q=0.5", true},
		{"application/json", false},
		{"*/*", false},
		{"", false},
		{"text/event-stream;q=0, application/json", false},
		{"application/json, text/event-stream;q=0.1", false},
	} {
		thread := newID("accept")
		body := runInput(thread, "r1", []any{userMessage("u1", say("an answer"))}, nil)
		if c.stream {
			if _, err := e.runStream(ctx, body, WithHeader("Accept", c.accept)); err != nil {
				p.addf("Accept %q: %v", c.accept, err)
			}
		} else {
			res, err := e.Do(ctx, http.MethodPost, "/v1/sessions", body, WithHeader("Accept", c.accept))
			if err := expectStatus(res, err, http.StatusAccepted); err != nil {
				p.addf("Accept %q: %v", c.accept, err)
			} else if ct := res.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
				p.addf("Accept %q answered with %s, want JSON", c.accept, ct)
			}
		}
		e.closeSession(ctx, thread)
	}
	return p.err()
}
