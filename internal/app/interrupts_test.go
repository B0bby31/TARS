package app_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/controlmcp"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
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
