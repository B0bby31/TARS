package app_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/controlmcp"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/memory"
	"github.com/b0bby31/tars/internal/store/postgres/pgtest"
	"github.com/b0bby31/tars/internal/stream"
)

// memoryReplica runs a replica in memory with scripted agents.
func memoryReplica(t *testing.T, tune func(*engine.Config)) *replica {
	t.Helper()
	cfg := fast()
	if tune != nil {
		tune(&cfg)
	}
	a := app.New(app.Config{Token: token, Profiles: testProfiles(), Engine: cfg, Stream: stream.Options{Keepalive: 100 * time.Millisecond}})
	a.Start()
	srv := httptest.NewServer(a.Handler)
	a.SetControlURL(srv.URL + controlmcp.Path)
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
		a.Close()
	})
	return &replica{app: a, srv: srv}
}

func ask(id string, then ...fakeharness.Step) fakeharness.Step {
	return fakeharness.Step{Permission: &fakeharness.PermissionStep{
		ToolCallID: id, Title: "May I " + id + "?", OnAllow: then, OnReject: []fakeharness.Step{{Say: "refused " + id}},
	}}
}

// stream posts a run and returns its frames.
func (r *replica) stream(t *testing.T, body map[string]any) []frame {
	t.Helper()
	res := r.call(t, http.MethodPost, "/v1/sessions", body, "Accept", "text/event-stream")
	defer res.Body.Close()
	fs, ended := frames(t, res, nil)
	if !ended || len(fs) == 0 {
		t.Fatalf("the stream did not end with a run: %+v", fs)
	}
	return fs
}

// interruptIDs returns the interrupts a run stopped at.
func interruptIDs(t *testing.T, fs []frame) []string {
	t.Helper()
	last := fs[len(fs)-1]
	outcome, _ := last.data["outcome"].(map[string]any)
	if last.typ != "RUN_FINISHED" || outcome["type"] != "interrupt" {
		t.Fatalf("the run ended with %s %v, want an interrupt", last.typ, last.data)
	}
	var out []string
	list, _ := outcome["interrupts"].([]any)
	for _, item := range list {
		out = append(out, item.(map[string]any)["id"].(string))
	}
	return out
}

// resume builds a resuming request from the session's history.
func (r *replica) resume(t *testing.T, thread, run string, entries ...map[string]any) map[string]any {
	t.Helper()
	history, _ := r.get(t, "/v1/sessions/"+thread+"/messages")["messages"].([]any)
	resume := make([]any, len(entries))
	for i, e := range entries {
		resume[i] = e
	}
	return map[string]any{"threadId": thread, "runId": run, "protocolVersion": "1.0", "messages": history, "resume": resume}
}

func allow(id string) map[string]any {
	return map[string]any{"interruptId": id, "status": "resolved", "payload": map[string]any{"optionId": "allow"}}
}

func (r *replica) pending(t *testing.T, thread string) int {
	t.Helper()
	items, _ := r.get(t, "/v1/interrupts?sessionId="+thread)["items"].([]any)
	return len(items)
}

// TestInterruptExpiry: past its expiresAt an interrupt cannot be resolved,
// only abandoned, and the session does not close by itself.
func TestInterruptExpiry(t *testing.T) {
	r := memoryReplica(t, func(c *engine.Config) { c.InterruptTTL = 300 * time.Millisecond })
	fs := r.stream(t, prompt("s-exp", "r1", "m1", ask("deploy", fakeharness.Step{Say: "deployed"})))
	id := interruptIDs(t, fs)[0]
	outcome := fs[len(fs)-1].data["outcome"].(map[string]any)
	expires, _ := outcome["interrupts"].([]any)[0].(map[string]any)["expiresAt"].(string)
	if at, err := time.Parse(time.RFC3339, expires); err != nil || time.Until(at) > time.Second {
		t.Fatalf("expiresAt = %q (%v)", expires, err)
	}
	time.Sleep(400 * time.Millisecond)
	if got := r.get(t, "/v1/sessions/s-exp")["status"]; got != "awaiting_interrupt" {
		t.Fatalf("the session is %v after its interrupt expired", got)
	}
	res := r.call(t, http.MethodPost, "/v1/sessions", r.resume(t, "s-exp", "r2", allow(id)))
	var body struct {
		Error struct {
			Code    string         `json:"code"`
			Details map[string]any `json:"details"`
		} `json:"error"`
	}
	_ = json.NewDecoder(res.Body).Decode(&body)
	res.Body.Close()
	if res.StatusCode != http.StatusGone || body.Error.Code != "INTERRUPT_EXPIRED" || body.Error.Details["interruptId"] != id {
		t.Fatalf("resolving an expired interrupt: %d %+v", res.StatusCode, body.Error)
	}
	fs = r.stream(t, r.resume(t, "s-exp", "r2", map[string]any{"interruptId": id, "status": "cancelled"}))
	if outcome, _ := fs[len(fs)-1].data["outcome"].(map[string]any); outcome["type"] != "cancelled" {
		t.Fatalf("abandoning an expired interrupt ended with %v", fs[len(fs)-1].data)
	}
	eventually(t, "the session to be idle", func() bool { return r.get(t, "/v1/sessions/s-exp")["status"] == "idle" })
}

// TestInterruptsInSequence: a turn that asks again after an answer stops
// its resuming run with a new interrupt, and a rejection reaches the agent.
func TestInterruptsInSequence(t *testing.T) {
	r := memoryReplica(t, nil)
	fs := r.stream(t, prompt("s-seq", "r1", "m1", fakeharness.Step{Say: "start "},
		ask("one", fakeharness.Step{Say: "one done "}, ask("two", fakeharness.Step{Say: "two done"}))))
	first := interruptIDs(t, fs)
	if len(first) != 1 || textOf(fs) != "start " {
		t.Fatalf("first run: %v %q", first, textOf(fs))
	}
	fs = r.stream(t, r.resume(t, "s-seq", "r2", allow(first[0])))
	second := interruptIDs(t, fs)
	if len(second) != 1 || second[0] == first[0] || textOf(fs) != "one done " {
		t.Fatalf("second run: %v %q", second, textOf(fs))
	}
	if n := r.pending(t, "s-seq"); n != 1 {
		t.Fatalf("%d interrupts pending, want the second alone", n)
	}
	// The first interrupt is spent.
	res := r.call(t, http.MethodPost, "/v1/sessions", r.resume(t, "s-seq", "r3", allow(first[0]), allow(second[0])))
	res.Body.Close()
	if res.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("answering a spent interrupt: %d", res.StatusCode)
	}
	fs = r.stream(t, r.resume(t, "s-seq", "r3", map[string]any{"interruptId": second[0], "status": "resolved", "payload": map[string]any{"optionId": "reject"}}))
	if last := fs[len(fs)-1]; last.typ != "RUN_FINISHED" || textOf(fs) != "refused two" {
		t.Fatalf("third run: %s %q", last.typ, textOf(fs))
	}
	eventually(t, "the session to be idle", func() bool { return r.get(t, "/v1/sessions/s-seq")["status"] == "idle" })
	// The whole exchange is one coherent history.
	var said string
	for _, m := range r.get(t, "/v1/sessions/s-seq/messages")["messages"].([]any) {
		if msg := m.(map[string]any); msg["role"] == "assistant" {
			text, _ := msg["content"].(string)
			said += text
		}
	}
	if said != "start one done refused two" {
		t.Fatalf("history says %q", said)
	}
}

// TestInterruptEndsWithItsSession: when the agent is lost or the session's
// lifetime runs out while it waits, the interrupt is cleared.
func TestInterruptEndsWithItsSession(t *testing.T) {
	r := memoryReplica(t, nil)
	crash := fakeharness.Step{Permission: &fakeharness.PermissionStep{
		ToolCallID: "tc", Title: "May I?", Meanwhile: []fakeharness.Step{{SleepMs: 200}, {Crash: true}},
	}}
	interruptIDs(t, r.stream(t, prompt("s-lost", "r1", "m1", crash)))
	eventually(t, "the session to fail", func() bool { return r.get(t, "/v1/sessions/s-lost")["status"] == "error" })
	if s := r.get(t, "/v1/sessions/s-lost"); s["pendingInterruptCount"] != float64(0) || r.pending(t, "s-lost") != 0 {
		t.Fatalf("a failed session still has interrupts: %v", s["pendingInterruptCount"])
	}

	body := prompt("s-old", "r1", "m1", ask("wait"))
	body["forwardedProps"] = map[string]any{"session": map[string]any{"lifecycle": map[string]any{"maxLifetimeSeconds": 1}}}
	interruptIDs(t, r.stream(t, body))
	eventually(t, "the session to expire", func() bool { return r.get(t, "/v1/sessions/s-old")["status"] == "closed" })
	if r.pending(t, "s-old") != 0 {
		t.Fatal("an expired session still has interrupts")
	}
}

// TestCancelAnswersOpenQuestions: cancelling a run whose agent has just
// asked ends it cancelled, with no interrupt left behind.
func TestCancelAnswersOpenQuestions(t *testing.T) {
	// A long flush interval keeps the question from ending the run first.
	r := memoryReplica(t, func(c *engine.Config) { c.FlushInterval = 2 * time.Second })
	res := r.call(t, http.MethodPost, "/v1/sessions", prompt("s-can", "r1", "m1", fakeharness.Step{Say: "x"}, ask("go")), "Accept", "text/event-stream")
	defer res.Body.Close()
	time.Sleep(300 * time.Millisecond) // the question is with the worker now
	cancel := r.call(t, http.MethodPost, "/v1/sessions/s-can/cancel", nil)
	cancel.Body.Close()
	if cancel.StatusCode != http.StatusAccepted {
		t.Fatalf("cancel answered %d", cancel.StatusCode)
	}
	fs, _ := frames(t, res, nil)
	if outcome, _ := fs[len(fs)-1].data["outcome"].(map[string]any); outcome["type"] != "cancelled" {
		t.Fatalf("the run ended with %v", fs[len(fs)-1].data)
	}
	eventually(t, "the session to be idle", func() bool { return r.get(t, "/v1/sessions/s-can")["status"] == "idle" })
	if r.pending(t, "s-can") != 0 {
		t.Fatal("a cancelled run left an interrupt behind")
	}
}

// TestInterruptAnsweredOnAnotherReplica: the answer is accepted by a
// replica that does not hold the agent, and reaches it through the store.
func TestInterruptAnsweredOnAnotherReplica(t *testing.T) {
	url, schema := pgtest.Schema(t)
	front := startReplica(t, url, schema, false, nil)
	startReplica(t, url, schema, true, nil)
	fs := front.stream(t, prompt("s-far", "r1", "m1", ask("ship", fakeharness.Step{Say: "shipped"})))
	id := interruptIDs(t, fs)[0]
	if front.pending(t, "s-far") != 1 {
		t.Fatal("the front replica's inbox does not show the interrupt")
	}
	fs = front.stream(t, front.resume(t, "s-far", "r2", allow(id)))
	if last := fs[len(fs)-1]; last.typ != "RUN_FINISHED" || textOf(fs) != "shipped" {
		t.Fatalf("the resuming run: %s %q", last.typ, textOf(fs))
	}
}

// deaf is a store whose command wake-ups never arrive, so that a session's
// worker sees what was queued for it only when it next polls.
type deaf struct{ store.Store }

func (d deaf) Subscribe(topic string) (<-chan struct{}, func()) {
	if strings.HasPrefix(topic, store.TopicSessionCommands("")) {
		return nil, func() {}
	}
	return d.Store.Subscribe(topic)
}

// TestCancelQueuedResume: a resuming run cancelled before the agent heard
// its answers leaves the agent's turn waiting for good. The turn is given
// up, and the session takes its next runs as if nothing had happened.
func TestCancelQueuedResume(t *testing.T) {
	cfg := fast()
	cfg.PollInterval = 400 * time.Millisecond
	a := app.New(app.Config{Token: token, Store: deaf{memory.New()}, Profiles: testProfiles(), Engine: cfg, Stream: stream.Options{Keepalive: 100 * time.Millisecond}})
	a.Start()
	srv := httptest.NewServer(a.Handler)
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
		a.Close()
	})
	r := &replica{app: a, srv: srv}

	fs := r.stream(t, prompt("s-wedge", "r1", "m1", fakeharness.Step{Say: "before "}, ask("deploy", fakeharness.Step{Say: "deployed"})))
	id := interruptIDs(t, fs)[0]
	// Accepted and cancelled between two looks of the worker.
	res := r.call(t, http.MethodPost, "/v1/sessions", r.resume(t, "s-wedge", "r2", allow(id)))
	res.Body.Close()
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("the resuming run answered %d", res.StatusCode)
	}
	res = r.call(t, http.MethodPost, "/v1/sessions/s-wedge/cancel", map[string]any{"runId": "r2"})
	var cancelled struct {
		Run     map[string]any `json:"run"`
		Session map[string]any `json:"session"`
	}
	_ = json.NewDecoder(res.Body).Decode(&cancelled)
	res.Body.Close()
	if res.StatusCode != http.StatusAccepted || cancelled.Run["status"] != "cancelled" || cancelled.Session["status"] != "idle" {
		t.Fatalf("cancelling the queued resuming run: %d %v %v", res.StatusCode, cancelled.Run["status"], cancelled.Session["status"])
	}
	if r.pending(t, "s-wedge") != 0 {
		t.Fatal("the interrupt is still pending")
	}

	// The next runs are ordinary turns of the same agent.
	for _, run := range []string{"r3", "r4"} {
		fs = r.stream(t, r.next(t, "s-wedge", run, "m-"+run, fakeharness.Step{Say: "said in " + run}))
		if last := fs[len(fs)-1]; last.typ != "RUN_FINISHED" || textOf(fs) != "said in "+run {
			t.Fatalf("%s after the cancelled resume ended with %s %v, said %q", run, last.typ, last.data, textOf(fs))
		}
	}
	if got := r.get(t, "/v1/sessions/s-wedge")["status"]; got != "idle" {
		t.Fatalf("the session is %v", got)
	}
}

// TestQuestionsAskedTogether: two permission requests open at once stop the
// run together and are answered together; abandoning one abandons the turn,
// and the record says so of both.
func TestQuestionsAskedTogether(t *testing.T) {
	// Long enough for both questions to reach the worker before the run stops.
	r := memoryReplica(t, func(c *engine.Config) { c.FlushInterval = 150 * time.Millisecond })
	both := func() fakeharness.Step {
		return fakeharness.Step{Permission: &fakeharness.PermissionStep{
			ToolCallID: "one", Title: "May I one?",
			Meanwhile: []fakeharness.Step{ask("two", fakeharness.Step{Say: "two done "})},
			OnAllow:   []fakeharness.Step{{Say: "one done"}}, OnReject: []fakeharness.Step{{Say: "refused one"}},
		}}
	}
	statuses := func(thread string) map[string]string {
		out := map[string]string{}
		_ = r.app.Engine.Store().WithSession(context.Background(), thread, func(tx store.SessionTx) error {
			all, _ := tx.Interrupts("")
			for _, i := range all {
				out[i.ID] = i.Status
			}
			return nil
		})
		return out
	}

	ids := interruptIDs(t, r.stream(t, prompt("s-both", "r1", "m1", both())))
	if len(ids) != 2 || r.pending(t, "s-both") != 2 {
		t.Fatalf("the run stopped for %v with %d pending, want two interrupts", ids, r.pending(t, "s-both"))
	}
	// One answer is not enough, and a resuming run brings no new message.
	res := r.call(t, http.MethodPost, "/v1/sessions", r.resume(t, "s-both", "r2", allow(ids[0])))
	res.Body.Close()
	if res.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("answering one of two interrupts: %d", res.StatusCode)
	}
	extra := r.resume(t, "s-both", "r2", allow(ids[0]), allow(ids[1]))
	extra["messages"] = append(extra["messages"].([]any), map[string]any{"id": "m-extra", "role": "user", "content": "and also"})
	res = r.call(t, http.MethodPost, "/v1/sessions", extra)
	res.Body.Close()
	if res.StatusCode != http.StatusUnprocessableEntity || r.pending(t, "s-both") != 2 {
		t.Fatalf("a resuming run with a new message: %d, %d pending", res.StatusCode, r.pending(t, "s-both"))
	}
	fs := r.stream(t, r.resume(t, "s-both", "r2", allow(ids[0]), allow(ids[1])))
	if last := fs[len(fs)-1]; last.typ != "RUN_FINISHED" || textOf(fs) != "two done one done" {
		t.Fatalf("both allowed: %s %q", last.typ, textOf(fs))
	}
	if got := statuses("s-both"); got[ids[0]] != "resolved" || got[ids[1]] != "resolved" {
		t.Fatalf("interrupts after both were answered: %v", got)
	}

	// One answered, one abandoned: the turn is abandoned.
	ids = interruptIDs(t, r.stream(t, prompt("s-mixed", "r1", "m1", both())))
	if len(ids) != 2 {
		t.Fatalf("the run stopped for %v", ids)
	}
	feed := r.call(t, http.MethodGet, "/v1/events?afterSeq="+strconv.Itoa(int(r.get(t, "/v1/sessions?limit=1")["fleetSeq"].(float64))), nil, "Accept", "text/event-stream")
	defer feed.Body.Close()
	fs = r.stream(t, r.resume(t, "s-mixed", "r2", allow(ids[0]), map[string]any{"interruptId": ids[1], "status": "cancelled"}))
	if outcome, _ := fs[len(fs)-1].data["outcome"].(map[string]any); outcome["type"] != "cancelled" || strings.Contains(textOf(fs), "done") {
		t.Fatalf("one of two abandoned ended with %v, said %q", fs[len(fs)-1].data, textOf(fs))
	}
	if got := statuses("s-mixed"); got[ids[0]] != "cancelled" || got[ids[1]] != "cancelled" {
		t.Fatalf("interrupts after one was abandoned: %v", got)
	}
	told := map[string]string{}
	frames(t, feed, func(f frame) bool {
		if f.typ == "interrupt.resolved" {
			told[f.data["interruptId"].(string)], _ = f.data["status"].(string)
		}
		return len(told) == 2
	})
	if told[ids[0]] != "cancelled" || told[ids[1]] != "cancelled" {
		t.Fatalf("the fleet feed said %v", told)
	}
	eventually(t, "the session to be idle", func() bool { return r.get(t, "/v1/sessions/s-mixed")["status"] == "idle" })
	if fs := r.stream(t, r.next(t, "s-mixed", "r3", "m3", fakeharness.Step{Say: "on we go"})); textOf(fs) != "on we go" {
		t.Fatalf("the run after the abandoned turn said %q", textOf(fs))
	}
}

// TestUsageAcrossTurns: a harness reports what its whole session has used;
// each run is charged what its part of a turn added, and the session's
// total is what the harness said last.
func TestUsageAcrossTurns(t *testing.T) {
	r := memoryReplica(t, nil)
	used := func(in, out int64) fakeharness.Step {
		return fakeharness.Step{Usage: &fakeharness.Usage{Model: "m", InputTokens: in, OutputTokens: out}}
	}
	usage := func(v any) (in, out float64) {
		list, _ := v.([]any)
		if len(list) != 1 {
			t.Fatalf("usage %v", v)
		}
		u := list[0].(map[string]any)
		in, _ = u["inputTokens"].(float64)
		out, _ = u["outputTokens"].(float64)
		return in, out
	}
	want := func(run string, in, out float64) {
		t.Helper()
		if gotIn, gotOut := usage(r.get(t, "/v1/sessions/s-use/runs/"+run)["usage"]); gotIn != in || gotOut != out {
			t.Fatalf("run %s used %v in, %v out; want %v and %v", run, gotIn, gotOut, in, out)
		}
	}
	r.stream(t, prompt("s-use", "r1", "m1", fakeharness.Step{Say: "one"}, used(100, 50)))
	want("r1", 100, 50)
	r.stream(t, r.next(t, "s-use", "r2", "m2", used(180, 60), fakeharness.Step{Say: "two"}, used(300, 120)))
	want("r2", 200, 70)
	// A turn that stops for a question is two runs.
	fs := r.stream(t, r.next(t, "s-use", "r3", "m3", used(350, 130), ask("go", used(400, 150), fakeharness.Step{Say: "three"}, used(500, 200))))
	want("r3", 50, 10)
	r.stream(t, r.resume(t, "s-use", "r4", allow(interruptIDs(t, fs)[0])))
	want("r4", 150, 70)
	r.stream(t, r.next(t, "s-use", "r5", "m5", fakeharness.Step{Say: "five"}, used(510, 201)))
	want("r5", 10, 1)
	eventually(t, "the session to be idle", func() bool { return r.get(t, "/v1/sessions/s-use")["status"] == "idle" })
	if in, out := usage(r.get(t, "/v1/sessions/s-use")["usage"]); in != 510 || out != 201 {
		t.Fatalf("the session used %v in, %v out; the harness reported 510 and 201", in, out)
	}
}

// announceCall has the agent announce a tool call before it knows what the
// call is called with, and fillCall go on with it: its input, when there is
// one, and its output.
func announceCall(id string) fakeharness.Step {
	return fakeharness.Step{Tool: &fakeharness.ToolStep{ID: id, Title: "Run " + id, Input: json.RawMessage(`{}`), Open: true}}
}

func fillCall(id, input string) fakeharness.Step {
	return fakeharness.Step{Tool: &fakeharness.ToolStep{ID: id, Input: json.RawMessage(input), Output: id + " ran"}}
}

// toolCalls checks that every tool call in the frames is started once,
// and given its arguments and ended once in the run that started it. It
// returns the arguments by call.
func toolCalls(t *testing.T, fs []frame) map[string]string {
	t.Helper()
	args, open := map[string]string{}, map[string]bool{}
	for _, f := range fs {
		id, _ := f.data["toolCallId"].(string)
		switch f.typ {
		case "RUN_STARTED", "RUN_FINISHED", "RUN_ERROR":
			if len(open) > 0 {
				t.Fatalf("%s with tool calls %v open", f.typ, open)
			}
		case "TOOL_CALL_START":
			if _, again := args[id]; again {
				t.Fatalf("tool call %q is started twice", id)
			}
			args[id], open[id] = "", true
		case "TOOL_CALL_ARGS":
			if !open[id] {
				t.Fatalf("arguments for tool call %q, which is not open", id)
			}
			args[id] += f.data["delta"].(string)
		case "TOOL_CALL_END":
			if !open[id] {
				t.Fatalf("tool call %q is ended and was not open", id)
			}
			delete(open, id)
		}
	}
	return args
}

// TestToolInputAfterAnInterrupt: an agent announces two tool calls before it
// knows what either is called with, and asks about the first. The run that
// stops for the question must not have the second call in it, which it could
// only close without arguments: that call is told once, with its arguments,
// in the run they arrive in, whether that is while the session waits or
// after the answer. The stream, its replay and the history agree.
func TestToolInputAfterAnInterrupt(t *testing.T) {
	r := memoryReplica(t, nil)
	fill, finish := fillCall("b", `{"cmd":"two"}`), fillCall("a", "")
	for thread, question := range map[string]fakeharness.Step{
		// The second call's input comes after the answer.
		"s-late": ask("a", fill, finish, fakeharness.Step{Say: "done"}),
		// It comes while the session waits for the answer.
		"s-held": {Permission: &fakeharness.PermissionStep{
			ToolCallID: "a", Title: "May I a?", Meanwhile: []fakeharness.Step{{SleepMs: 300}, fill},
			OnAllow: []fakeharness.Step{finish, {Say: "done"}},
		}},
	} {
		first := r.stream(t, prompt(thread, "r1", "m1", announceCall("a"), announceCall("b"), question))
		id := interruptIDs(t, first)[0]
		if got := toolCalls(t, first); len(got) != 1 || got["a"] != "{}" {
			t.Fatalf("%s: the interrupted run has the tool calls %v, want the one asked about", thread, got)
		}
		if thread == "s-held" {
			time.Sleep(500 * time.Millisecond) // the input is with the worker now
		}
		second := r.stream(t, r.resume(t, thread, "r2", allow(id)))
		if last := second[len(second)-1]; last.typ != "RUN_FINISHED" || textOf(second) != "done" {
			t.Fatalf("%s: the resuming run ended with %s %v, said %q", thread, last.typ, last.data, textOf(second))
		}
		if got := toolCalls(t, second); len(got) != 1 || got["b"] != `{"cmd":"two"}` {
			t.Fatalf("%s: the resuming run has the tool calls %v, want b with its arguments", thread, got)
		}
		results := map[string]string{}
		for _, f := range second {
			if f.typ == "TOOL_CALL_RESULT" {
				results[f.data["toolCallId"].(string)], _ = f.data["content"].(string)
			}
		}
		if results["a"] != "a ran" || results["b"] != "b ran" {
			t.Fatalf("%s: the results are %v", thread, results)
		}
		// Read again from the log, both runs are as they were streamed.
		if got := toolCalls(t, r.log(t, thread, finished("r2"))); len(got) != 2 || got["a"] != "{}" || got["b"] != `{"cmd":"two"}` {
			t.Fatalf("%s: the replayed log has the tool calls %v", thread, got)
		}
		stored := map[string]string{}
		for _, m := range r.get(t, "/v1/sessions/"+thread+"/messages")["messages"].([]any) {
			list, _ := m.(map[string]any)["toolCalls"].([]any)
			for _, c := range list {
				call := c.(map[string]any)
				if _, again := stored[call["id"].(string)]; again {
					t.Fatalf("%s: the history has tool call %v twice", thread, call["id"])
				}
				stored[call["id"].(string)], _ = call["function"].(map[string]any)["arguments"].(string)
			}
		}
		if len(stored) != 2 || stored["a"] != "{}" || stored["b"] != `{"cmd":"two"}` {
			t.Fatalf("%s: the history has the tool calls %v", thread, stored)
		}
	}
}
