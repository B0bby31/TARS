package app_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/b0bby31/tars/internal/acplink"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/pkg/api"
)

// sleepy is a prompt for a session that hibernates a second after a run.
func sleepy(thread, run, msg string, steps ...fakeharness.Step) map[string]any {
	body := prompt(thread, run, msg, steps...)
	body["forwardedProps"] = map[string]any{"session": map[string]any{"lifecycle": map[string]any{"onIdle": "hibernate", "idleTtlSeconds": 1}}}
	return body
}

// next is a follow-up run: the history, then a new message.
func (r *replica) next(t *testing.T, thread, run, msg string, steps ...fakeharness.Step) map[string]any {
	t.Helper()
	history, _ := r.get(t, "/v1/sessions/"+thread+"/messages")["messages"].([]any)
	body := prompt(thread, run, msg, steps...)
	body["messages"] = append(history, body["messages"].([]any)...)
	return body
}

func (r *replica) status(t *testing.T, thread string) string {
	t.Helper()
	status, _ := r.get(t, "/v1/sessions/"+thread)["status"].(string)
	return status
}

func (r *replica) log(t *testing.T, thread string, until func(frame) bool) []frame {
	t.Helper()
	res := r.call(t, http.MethodGet, "/v1/sessions/"+thread+"/events?afterSeq=0", nil, "Accept", "text/event-stream")
	defer res.Body.Close()
	fs, _ := frames(t, res, until)
	return fs
}

func finished(run string) func(frame) bool {
	return func(f frame) bool { return f.typ == "RUN_FINISHED" && f.data["runId"] == run }
}

// TestHibernation: an idle session gives up its agent and keeps its
// conversation. The next run wakes it; the agent that comes back remembers
// what was said, and the event log has every event once.
func TestHibernation(t *testing.T) {
	r := memoryReplica(t, nil)
	if r.get(t, "/v1/capabilities")["capabilities"].(map[string]any)["hibernation"] != true {
		t.Fatal("hibernation is not advertised")
	}
	r.stream(t, sleepy("nap", "r1", "m1", fakeharness.Step{Say: "one"}))
	eventually(t, "the session to hibernate", func() bool { return r.status(t, "nap") == "hibernated" })
	asleep := len(r.log(t, "nap", finished("r1")))

	// Asleep: nothing runs, nothing to cancel, the conversation is there.
	res := r.call(t, http.MethodPost, "/v1/sessions/nap/cancel", nil)
	var problem map[string]map[string]any
	_ = json.NewDecoder(res.Body).Decode(&problem)
	res.Body.Close()
	if res.StatusCode != http.StatusConflict || problem["error"]["code"] != api.CodeRunNotActive {
		t.Errorf("cancel while hibernated: %d %v", res.StatusCode, problem)
	}
	if got := r.get(t, "/v1/sessions/nap/messages")["messages"].([]any); len(got) != 2 {
		t.Fatalf("messages while hibernated: %v", got)
	}
	if listed := r.get(t, "/v1/sessions?status=hibernated")["items"].([]any); len(listed) != 1 {
		t.Errorf("sessions listed as hibernated: %v", listed)
	}

	// Awake: the harness has the turn it had, and is given only what is new.
	fs := r.stream(t, r.next(t, "nap", "r2", "m2", fakeharness.Step{Recall: true}))
	if got := textOf(fs); got != "recall turns=1 blocks=1 replies=one" {
		t.Fatalf("after waking the agent says %q", got)
	}
	// The harness replayed the conversation while it loaded. None of that
	// is in the log: after the first run's events come the second run's.
	all := r.log(t, "nap", finished("r2"))
	if all[asleep].typ != "RUN_STARTED" || all[asleep].data["runId"] != "r2" {
		t.Fatalf("after the first run's %d events comes %v", asleep, all[asleep])
	}
	for i, f := range all {
		if f.seq != int64(i+1) {
			t.Fatalf("event %d has seq %d", i, f.seq)
		}
	}
	said := 0
	for _, f := range all {
		if f.typ == "TEXT_MESSAGE_CONTENT" && f.data["delta"] == "one" {
			said++
		}
	}
	if said != 1 {
		t.Fatalf("the first answer is in the log %d times", said)
	}
	if got := r.get(t, "/v1/sessions/nap/messages")["messages"].([]any); len(got) != 4 {
		t.Fatalf("messages after waking: %d", len(got))
	}

	// The fleet saw it sleep and wake through admission.
	feed := r.call(t, http.MethodGet, "/v1/events?afterSeq=0", nil, "Accept", "text/event-stream")
	var statuses []string
	frames(t, feed, func(f frame) bool {
		if f.typ == "session.updated" && f.data["sessionId"] == "nap" {
			if s := f.data["status"].(string); len(statuses) == 0 || statuses[len(statuses)-1] != s {
				statuses = append(statuses, s)
			}
		}
		return f.typ == "run.updated" && f.data["runId"] == "r2" && f.data["status"] == "succeeded"
	})
	feed.Body.Close()
	if got := strings.Join(statuses, " "); !strings.HasPrefix(got, "queued starting running idle hibernated queued starting running") {
		t.Fatalf("the session went through: %s", got)
	}

	// And again: it sleeps and wakes as often as it is used.
	eventually(t, "the session to hibernate again", func() bool { return r.status(t, "nap") == "hibernated" })
	if got := textOf(r.stream(t, r.next(t, "nap", "r3", "m3", fakeharness.Step{Recall: true}))); !strings.HasPrefix(got, "recall turns=2 blocks=1 replies=one|recall turns=1") {
		t.Fatalf("after waking twice the agent says %q", got)
	}

	// A hibernated session closes like any other.
	eventually(t, "the session to hibernate a third time", func() bool { return r.status(t, "nap") == "hibernated" })
	res = r.call(t, http.MethodPost, "/v1/sessions/nap/close", nil)
	res.Body.Close()
	if res.StatusCode != http.StatusOK || r.status(t, "nap") != "closed" {
		t.Fatalf("closing a hibernated session: %d, %s", res.StatusCode, r.status(t, "nap"))
	}
}

// TestWakingWithoutTheHarnessRecord: a harness that has lost its record of
// the session starts a new one and is told what was said, once.
func TestWakingWithoutTheHarnessRecord(t *testing.T) {
	r := memoryReplica(t, nil)
	r.stream(t, sleepy("lost", "r1", "m1", fakeharness.Step{Say: "the answer is 42"}))
	eventually(t, "the session to hibernate", func() bool { return r.status(t, "lost") == "hibernated" })
	memory := &r.app.Runtime.Memory
	for _, id := range memory.Sessions() {
		memory.Forget(id)
	}

	// Two blocks: the conversation so far, then the new message.
	fs := r.stream(t, r.next(t, "lost", "r2", "m2", fakeharness.Step{Recall: true}))
	if got := textOf(fs); got != "recall turns=0 blocks=2 replies=" {
		t.Fatalf("a harness without its record says %q", got)
	}
	// From then on the harness remembers by itself.
	fs = r.stream(t, r.next(t, "lost", "r3", "m3", fakeharness.Step{Recall: true}))
	if got := textOf(fs); !strings.HasPrefix(got, "recall turns=1 blocks=1 ") {
		t.Fatalf("on the turn after, the harness says %q", got)
	}
	// What it was told is what clients were told.
	var history []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	}
	raw, _ := json.Marshal(r.get(t, "/v1/sessions/lost/messages")["messages"])
	_ = json.Unmarshal(raw, &history)
	if len(history) != 6 {
		t.Fatalf("history: %s", raw)
	}
	seed := acplink.Seed(nil)
	if seed != "" {
		t.Fatalf("a seed of nothing is %q", seed)
	}
}

// TestHibernationHoldsNoSlot: what a sleeping session costs.
func TestHibernationHoldsNoSlot(t *testing.T) {
	r := memoryReplica(t, func(c *engine.Config) { c.MaxActiveSessions = 1 })

	// A sleeping session holds no slot: another runs meanwhile, and the
	// sleeper waits its turn to wake.
	r.stream(t, sleepy("a", "r1", "m1", fakeharness.Step{Say: "a1"}))
	eventually(t, "a to hibernate", func() bool { return r.status(t, "a") == "hibernated" })
	res := r.call(t, http.MethodPost, "/v1/sessions", prompt("b", "r1", "m1", fakeharness.Step{Hang: true}))
	res.Body.Close()
	eventually(t, "b to run in the slot a gave up", func() bool { return r.status(t, "b") == "running" })
	res = r.call(t, http.MethodPost, "/v1/sessions", r.next(t, "a", "r2", "m2", fakeharness.Step{Recall: true}))
	res.Body.Close()
	if res.StatusCode != http.StatusAccepted && res.StatusCode != http.StatusOK {
		t.Fatalf("waking a answered %d", res.StatusCode)
	}
	if got := r.status(t, "a"); got != "queued" {
		t.Fatalf("a woke into %s while b holds the only slot", got)
	}
	res = r.call(t, http.MethodPost, "/v1/sessions/b/close", nil)
	res.Body.Close()
	eventually(t, "a to wake and answer", func() bool {
		run := r.get(t, "/v1/sessions/a/runs/r2")
		return run["status"] == "succeeded"
	})
	if got := textOf(r.log(t, "a", finished("r2"))); !strings.HasSuffix(got, "recall turns=1 blocks=1 replies=a1") {
		t.Fatalf("a says %q", got)
	}
}
