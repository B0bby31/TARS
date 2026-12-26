package app_test

import (
	"testing"

	"github.com/b0bby31/tars/internal/fakeharness"
)

// TestKillReplicaWhileAToolCallWaitsForItsInput: an agent announces two
// tool calls, asks about the first, and the replica holding the session
// dies while it waits. The replica that takes over knows the second call
// only from the state the first one stored; it still tells it once, with
// the arguments that come after the answer.
func TestKillReplicaWhileAToolCallWaitsForItsInput(t *testing.T) {
	c := newCluster(t, 2, 1, nil, nil)
	c.submit(prompt("chaos-args", "r1", "m1", announceCall("a"), announceCall("b"),
		ask("a", fillCall("b", `{"cmd":"two"}`), fillCall("a", ""), fakeharness.Step{Say: "done"})))
	fs := c.follow("chaos-args", "r1")
	id := interruptIDs(t, fs)[0]
	if got := toolCalls(t, fs); len(got) != 1 || got["a"] != "{}" {
		t.Fatalf("the interrupted run has the tool calls %v, want the one asked about", got)
	}
	c.end(c.holder("chaos-args"), false)
	eventually(t, "the other replica to hold the session", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, m := range c.replicas {
			if m.live && m.app.Engine.Holds("chaos-args") {
				return true
			}
		}
		return false
	})
	c.submit(c.any().resume(t, "chaos-args", "r2", allow(id)))
	fs = c.follow("chaos-args", "r2")
	if got := toolCalls(t, fs); len(got) != 2 || got["a"] != "{}" || got["b"] != `{"cmd":"two"}` || textOf(fs) != "done" || terminals(fs, "r2") != 1 {
		t.Fatalf("after the answer the log has the tool calls %v and says %q", got, textOf(fs))
	}
	var stored []any
	for _, m := range c.any().get(t, "/v1/sessions/chaos-args/messages")["messages"].([]any) {
		list, _ := m.(map[string]any)["toolCalls"].([]any)
		stored = append(stored, list...)
	}
	if len(stored) != 2 {
		t.Fatalf("the history has the tool calls %v", stored)
	}
	for _, call := range stored {
		c := call.(map[string]any)
		if want := map[string]any{"a": "{}", "b": `{"cmd":"two"}`}[c["id"].(string)]; c["function"].(map[string]any)["arguments"] != want {
			t.Fatalf("the history has the tool call %v", c)
		}
	}
}

// TestUsageAcrossHibernation: a harness that loads its session goes on
// counting where it was. The run that wakes the session is charged what it
// added, not everything the session has used.
func TestUsageAcrossHibernation(t *testing.T) {
	a, srv := startLocal(t)
	r := &replica{srv: srv, app: a}
	used := func(in, out int64) fakeharness.Step {
		return fakeharness.Step{Usage: &fakeharness.Usage{Model: "m", InputTokens: in, OutputTokens: out}}
	}
	want := func(run string, in, out float64) {
		t.Helper()
		list, _ := r.get(t, "/v1/sessions/nap-use/runs/"+run)["usage"].([]any)
		if len(list) != 1 {
			t.Fatalf("run %s has the usage %v", run, list)
		}
		if u := list[0].(map[string]any); u["inputTokens"] != in || u["outputTokens"] != out {
			t.Fatalf("run %s used %v in, %v out; want %v and %v", run, u["inputTokens"], u["outputTokens"], in, out)
		}
	}
	r.stream(t, sleepy("nap-use", "r1", "m1", used(100, 50), fakeharness.Step{Say: "one"}))
	want("r1", 100, 50)
	eventually(t, "the session to hibernate", func() bool { return r.status(t, "nap-use") == "hibernated" })
	r.stream(t, r.next(t, "nap-use", "r2", "m2", used(130, 60), fakeharness.Step{Say: "two"}))
	want("r2", 30, 10)
	res := r.call(t, "POST", "/v1/sessions/nap-use/close", nil)
	res.Body.Close()
}
