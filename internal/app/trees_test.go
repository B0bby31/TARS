package app_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/controlmcp"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/postgres/pgtest"
	"github.com/b0bby31/tars/pkg/api"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// testProfiles are the development profiles, with a lead that may also
// spawn "structured", and a planner that spawns but may not answer its
// children's interrupts.
func testProfiles() app.DevSet {
	set := app.DevProfiles()
	for i, p := range set.StaticProfiles {
		if p.Name == app.LeadProfile {
			planner := p
			planner.Name = "planner"
			set.StaticProfiles[i].Orchestration.AllowedChildProfiles = []string{engine.DefaultProfile, "structured"}
			set.StaticProfiles = append(set.StaticProfiles, planner)
			break
		}
	}
	return set
}

func script(steps ...fakeharness.Step) string {
	return fakeharness.Script{Steps: steps}.Prompt("")
}

func callTool(id, tool string, args any) fakeharness.Step {
	raw, _ := json.Marshal(args)
	return fakeharness.Step{CallTool: &fakeharness.MCPCall{ID: id, Server: controlmcp.ServerName, Tool: tool, Args: raw}}
}

// toolResult returns what a tool call of a run answered.
func toolResult(t *testing.T, fs []frame, id string) string {
	t.Helper()
	for _, f := range fs {
		if f.typ == "TOOL_CALL_RESULT" && f.data["toolCallId"] == id {
			content, _ := f.data["content"].(string)
			return content
		}
	}
	t.Fatalf("no result of tool call %q among %d frames", id, len(fs))
	return ""
}

func decode(t *testing.T, raw string) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		t.Fatalf("tool result is not JSON: %v: %s", err, raw)
	}
	return out
}

// leadPrompt starts a session with a profile and a script.
func leadPrompt(thread, profile string, session map[string]any, steps ...fakeharness.Step) map[string]any {
	body := prompt(thread, "r1", "m1", steps...)
	if session == nil {
		session = map[string]any{}
	}
	session["profile"] = profile
	body["forwardedProps"] = map[string]any{"session": session}
	return body
}

// control calls the control plane as a session would, with a token minted
// for the test. Minting replaces the token the session's agent holds.
func (r *replica) control(t *testing.T, sessionID string) func(tool string, args any) (string, bool) {
	t.Helper()
	token, err := r.app.Engine.ControlToken(context.Background(), sessionID)
	if err != nil || token == "" {
		t.Fatalf("control token of %s: %q %v", sessionID, token, err)
	}
	return r.controlWith(t, token)
}

type bearer struct{ token string }

func (b bearer) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+b.token)
	return http.DefaultTransport.RoundTrip(req)
}

func (r *replica) controlWith(t *testing.T, token string) func(tool string, args any) (string, bool) {
	t.Helper()
	return func(tool string, args any) (string, bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil)
		cs, err := client.Connect(ctx, &mcp.StreamableClientTransport{
			Endpoint: r.srv.URL + controlmcp.Path, HTTPClient: &http.Client{Transport: bearer{token}}, DisableStandaloneSSE: true,
		}, nil)
		if err != nil {
			return "connect: " + err.Error(), true
		}
		defer cs.Close()
		if args == nil {
			args = map[string]any{}
		}
		res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: args})
		if err != nil {
			return err.Error(), true
		}
		var parts []string
		for _, c := range res.Content {
			if text, ok := c.(*mcp.TextContent); ok {
				parts = append(parts, text.Text)
			}
		}
		return strings.Join(parts, "\n"), res.IsError
	}
}

// must calls a tool that has to succeed and decodes its answer.
func must(t *testing.T, call func(string, any) (string, bool), tool string, args any) map[string]any {
	t.Helper()
	out, failed := call(tool, args)
	if failed {
		t.Fatalf("%s failed: %s", tool, out)
	}
	return decode(t, out)
}

// refused calls a tool that has to fail with the given code.
func refused(t *testing.T, call func(string, any) (string, bool), tool string, args any, code string) {
	t.Helper()
	out, failed := call(tool, args)
	if !failed || !strings.Contains(out, code) {
		t.Fatalf("%s: got %q (failed %v), want %s", tool, out, failed, code)
	}
}

func children(t *testing.T, r *replica, parent string) []map[string]any {
	t.Helper()
	var out []map[string]any
	items, _ := r.get(t, "/v1/sessions/"+parent+"/tree")["children"].([]any)
	for _, item := range items {
		out = append(out, item.(map[string]any)["session"].(map[string]any))
	}
	return out
}

// TestLeadDelegates: an agent with the control plane spawns two workers,
// waits for both and has their results. Every agent is a harness process
// behind a relay, holding only the token it was sent.
func TestLeadDelegates(t *testing.T) {
	_, srv := startLocal(t)
	r := &replica{srv: srv}
	worker := func(notes string) map[string]any {
		return map[string]any{"profile": "structured", "prompt": script(
			fakeharness.Step{Say: "working on " + notes},
			fakeharness.Step{Result: json.RawMessage(`{"passed":true,"notes":"` + notes + `"}`)},
		)}
	}
	fs := r.stream(t, leadPrompt("s-lead", app.LeadProfile, nil,
		callTool("profiles", "list_profiles", nil),
		callTool("spawn-a", "spawn_session", worker("alpha")),
		callTool("spawn-b", "spawn_session", worker("beta")),
		callTool("wait", "wait_for_runs", map[string]any{"timeoutSeconds": 60}),
		fakeharness.Step{Say: "both reported"},
	))
	if last := fs[len(fs)-1]; last.typ != "RUN_FINISHED" || textOf(fs) != "both reported" {
		t.Fatalf("the lead's run ended with %s %v, said %q", last.typ, last.data, textOf(fs))
	}
	var names []string
	for _, p := range decode(t, toolResult(t, fs, "profiles"))["profiles"].([]any) {
		names = append(names, p.(map[string]any)["name"].(string))
	}
	if strings.Join(names, ",") != "default,structured" {
		t.Fatalf("list_profiles offered %v", names)
	}
	a, b := decode(t, toolResult(t, fs, "spawn-a")), decode(t, toolResult(t, fs, "spawn-b"))
	waited := decode(t, toolResult(t, fs, "wait"))
	runs, _ := waited["runs"].([]any)
	if waited["done"] != true || len(runs) != 2 {
		t.Fatalf("wait_for_runs: %v", waited)
	}
	notes := map[string]string{}
	for _, item := range runs {
		report := item.(map[string]any)
		run := report["run"].(map[string]any)
		result, _ := run["result"].(map[string]any)
		if run["status"] != "succeeded" || result["passed"] != true {
			t.Fatalf("a worker's run: %v", report)
		}
		notes[report["sessionId"].(string)], _ = result["notes"].(string)
	}
	if notes[a["sessionId"].(string)] != "alpha" || notes[b["sessionId"].(string)] != "beta" {
		t.Fatalf("results by session: %v (spawned %v and %v)", notes, a["sessionId"], b["sessionId"])
	}

	// The children are sessions like any other, and hang off their parent.
	kids := children(t, r, "s-lead")
	if len(kids) != 2 || kids[0]["sessionId"] != a["sessionId"] || kids[1]["sessionId"] != b["sessionId"] {
		t.Fatalf("tree: %v", kids)
	}
	for _, kid := range kids {
		if kid["parentSessionId"] != "s-lead" || kid["depth"] != float64(1) || kid["profile"] != "structured" {
			t.Fatalf("child: %v", kid)
		}
	}
	listed, _ := r.get(t, "/v1/sessions?parentSessionId=s-lead&depth=1")["items"].([]any)
	if len(listed) != 2 {
		t.Fatalf("the list holds %d children of the lead", len(listed))
	}
	// A user can talk to a child directly.
	child := a["sessionId"].(string)
	eventually(t, "the child to be idle", func() bool { return r.get(t, "/v1/sessions/"+child)["status"] == "idle" })
	history, _ := r.get(t, "/v1/sessions/"+child+"/messages")["messages"].([]any)
	body := prompt(child, "r-user", "m-user", fakeharness.Step{Say: "hello from the child"})
	body["messages"] = append(history, body["messages"].([]any)...)
	if fs := r.stream(t, body); textOf(fs) != "hello from the child" {
		t.Fatalf("a run on the child said %q", textOf(fs))
	}

	// Closing the parent closes its children.
	res := r.call(t, http.MethodPost, "/v1/sessions/s-lead/close", nil)
	res.Body.Close()
	for _, kid := range children(t, r, "s-lead") {
		if kid["status"] != "closed" {
			t.Fatalf("child %v is %v after its parent closed", kid["sessionId"], kid["status"])
		}
	}
}

// TestSpawnGuardrails: who may call the control plane, what it may spawn
// and how much, and that it sees only its own children.
func TestSpawnGuardrails(t *testing.T) {
	r := memoryReplica(t, nil)
	hang := script(fakeharness.Step{Say: "busy"}, fakeharness.Step{Hang: true})
	r.stream(t, leadPrompt("g-lead", app.LeadProfile, nil, fakeharness.Step{Say: "ready"}))
	r.stream(t, leadPrompt("g-other", app.LeadProfile, nil, fakeharness.Step{Say: "ready"}))
	r.stream(t, leadPrompt("g-worker", engine.DefaultProfile, nil, fakeharness.Step{Say: "ready"}))

	// Only a session whose profile spawns has a token at all.
	if token, err := r.app.Engine.ControlToken(context.Background(), "g-worker"); err != nil || token != "" {
		t.Fatalf("a worker was given a control token: %q %v", token, err)
	}
	for name, token := range map[string]string{"none": "", "the API token": "test-token", "garbage": "abc.def", "a made-up one": "Zy1sZWFk.AAAA"} {
		req, _ := http.NewRequest(http.MethodPost, r.srv.URL+controlmcp.Path, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusUnauthorized {
			t.Fatalf("/mcp with %s as token answered %d", name, res.StatusCode)
		}
	}

	lead, other := r.control(t, "g-lead"), r.control(t, "g-other")
	refused(t, lead, "spawn_session", map[string]any{"profile": app.LeadProfile, "prompt": "x"}, "FORBIDDEN")
	refused(t, lead, "spawn_session", map[string]any{"profile": "unavailable", "prompt": "x"}, "FORBIDDEN")
	refused(t, lead, "spawn_session", map[string]any{"profile": "nope", "prompt": "x"}, "FORBIDDEN")
	refused(t, lead, "spawn_session", map[string]any{"profile": engine.DefaultProfile, "prompt": " "}, "INVALID_INPUT")
	refused(t, lead, "spawn_session", map[string]any{"profile": engine.DefaultProfile, "prompt": "x", "idleTtlSeconds": -1}, "INVALID_INPUT")
	if len(children(t, r, "g-lead")) != 0 {
		t.Fatal("a refused spawn left a session behind")
	}

	first := must(t, lead, "spawn_session", map[string]any{"profile": engine.DefaultProfile, "prompt": hang, "idleTtlSeconds": 60})
	// More idle time than the child's profile allows is capped, not refused.
	second := must(t, lead, "spawn_session", map[string]any{"profile": engine.DefaultProfile, "prompt": hang, "idleTtlSeconds": 999999})
	if s := r.get(t, "/v1/sessions/"+second["sessionId"].(string)); s["lifecycle"].(map[string]any)["idleTtlSeconds"] != float64(1800) {
		t.Fatalf("the capped child: %v", s["lifecycle"])
	}
	refused(t, lead, "spawn_session", map[string]any{"profile": engine.DefaultProfile, "prompt": hang}, "CONCURRENCY_LIMIT")
	one, two := first["sessionId"].(string), second["sessionId"].(string)
	if s := r.get(t, "/v1/sessions/"+one); s["parentSessionId"] != "g-lead" || s["depth"] != float64(1) || s["lifecycle"].(map[string]any)["idleTtlSeconds"] != float64(60) {
		t.Fatalf("the child: %v", s)
	}

	// A parent sees and acts on its own children only.
	for _, tool := range []string{"get_session", "cancel_session", "close_session", "get_session_logs"} {
		refused(t, other, tool, map[string]any{"sessionId": one}, "NOT_FOUND")
		refused(t, lead, tool, map[string]any{"sessionId": "g-other"}, "NOT_FOUND")
	}
	refused(t, other, "resolve_interrupt", map[string]any{"sessionId": one, "answers": []any{map[string]any{"interruptId": "x"}}}, "NOT_FOUND")
	refused(t, other, "wait_for_runs", map[string]any{"runs": []any{map[string]any{"sessionId": one}}}, "NOT_FOUND")
	if out := must(t, other, "wait_for_runs", nil); out["done"] != true || len(out["runs"].([]any)) != 0 {
		t.Fatalf("waiting with no children: %v", out)
	}

	// Waiting times out while the children hang; cancelling one ends its run.
	eventually(t, "the children to run", func() bool {
		return r.get(t, "/v1/sessions/"+one)["status"] == "running" && r.get(t, "/v1/sessions/"+two)["status"] == "running"
	})
	if out := must(t, lead, "wait_for_runs", map[string]any{"timeoutSeconds": 1}); out["done"] != false || len(out["runs"].([]any)) != 2 {
		t.Fatalf("waiting on hanging children: %v", out)
	}
	if out := must(t, lead, "cancel_session", map[string]any{"sessionId": one}); out["runId"] != first["runId"] {
		t.Fatalf("cancel_session: %v", out)
	}
	out := must(t, lead, "wait_for_runs", map[string]any{"runs": []any{map[string]any{"sessionId": one, "runId": first["runId"]}}, "timeoutSeconds": 20})
	if run := out["runs"].([]any)[0].(map[string]any)["run"].(map[string]any); out["done"] != true || run["status"] != "cancelled" {
		t.Fatalf("waiting on a cancelled run: %v", out)
	}
	if got := must(t, lead, "get_session", map[string]any{"sessionId": one}); got["sessionStatus"] != "idle" {
		t.Fatalf("get_session: %v", got)
	}

	// A closed child frees its place.
	if out := must(t, lead, "close_session", map[string]any{"sessionId": two}); out["sessionStatus"] != "closed" {
		t.Fatalf("close_session: %v", out)
	}
	third := must(t, lead, "spawn_session", map[string]any{"profile": engine.DefaultProfile, "prompt": hang})

	// A child cannot be run as someone else's, nor made a parent.
	if _, err := r.app.Engine.ControlToken(context.Background(), one); err != nil {
		t.Fatal(err)
	}
	if s, _ := r.app.Engine.Store().GetSession(context.Background(), one); s.ControlTokenHash != "" {
		t.Fatal("a child was given a control token")
	}

	// A closed parent's token is dead, and its children go with it.
	token, err := r.app.Engine.ControlToken(context.Background(), "g-lead")
	if err != nil {
		t.Fatal(err)
	}
	old := r.controlWith(t, token)
	must(t, old, "list_profiles", nil)
	res := r.call(t, http.MethodPost, "/v1/sessions/g-lead/close?cascade=false", nil)
	res.Body.Close()
	if out, failed := old("list_profiles", nil); !failed {
		t.Fatalf("a closed session still reaches the control plane: %s", out)
	}
	// cascade=false left the children alone.
	if s := r.get(t, "/v1/sessions/"+third["sessionId"].(string)); s["status"] == "closed" {
		t.Fatal("cascade=false closed a child")
	}
	// Closing again, cascading, finishes the job.
	res = r.call(t, http.MethodPost, "/v1/sessions/g-lead/close", nil)
	res.Body.Close()
	for _, kid := range children(t, r, "g-lead") {
		if kid["status"] != "closed" {
			t.Fatalf("child %v is %v after a cascading close", kid["sessionId"], kid["status"])
		}
	}
}

// TestParentAnswersChildInterrupt: a parent whose profile allows it answers
// a child's interrupt; one whose profile does not is refused. API clients
// can answer either way.
func TestParentAnswersChildInterrupt(t *testing.T) {
	r := memoryReplica(t, nil)
	asking := script(ask("deploy", fakeharness.Step{Say: "deployed"}))
	r.stream(t, leadPrompt("i-lead", app.LeadProfile, nil, fakeharness.Step{Say: "ready"}))
	r.stream(t, leadPrompt("i-planner", "planner", nil, fakeharness.Step{Say: "ready"}))

	lead := r.control(t, "i-lead")
	spawned := must(t, lead, "spawn_session", map[string]any{"profile": engine.DefaultProfile, "prompt": asking})
	child := spawned["sessionId"].(string)
	// The wait returns as soon as the child needs an answer.
	waited := must(t, lead, "wait_for_runs", map[string]any{"timeoutSeconds": 30})
	report := waited["runs"].([]any)[0].(map[string]any)
	pending, _ := report["pendingInterrupts"].([]any)
	if waited["done"] != true || report["sessionStatus"] != "awaiting_interrupt" || len(pending) != 1 {
		t.Fatalf("waiting on a child that asks: %v", waited)
	}
	id := pending[0].(map[string]any)["interrupt"].(map[string]any)["id"].(string)
	refused(t, lead, "resolve_interrupt", map[string]any{"sessionId": child, "answers": []any{
		map[string]any{"interruptId": id, "payload": map[string]any{"optionId": "nope"}}}}, "INVALID_INPUT")
	resumed := must(t, lead, "resolve_interrupt", map[string]any{"sessionId": child, "answers": []any{
		map[string]any{"interruptId": id, "payload": map[string]any{"optionId": "allow"}}}})
	done := must(t, lead, "wait_for_runs", map[string]any{"runs": []any{map[string]any{"sessionId": child, "runId": resumed["runId"]}}, "timeoutSeconds": 30})
	if run := done["runs"].([]any)[0].(map[string]any)["run"].(map[string]any); run["status"] != "succeeded" {
		t.Fatalf("the resuming run: %v", done)
	}
	// The answer is recorded as the parent's.
	var by string
	_ = r.app.Engine.Store().WithSession(context.Background(), child, func(tx store.SessionTx) error {
		all, err := tx.Interrupts("")
		if err != nil || len(all) != 1 {
			t.Fatalf("interrupts of the child: %v %v", all, err)
		}
		by = all[0].ResolvedBy
		return nil
	})
	if by != "session:i-lead" {
		t.Fatalf("the interrupt was resolved by %q", by)
	}
	if run := r.get(t, "/v1/sessions/"+child+"/runs/"+resumed["runId"].(string)); run["status"] != string(api.RunStatusSucceeded) {
		t.Fatalf("the resuming run over the API: %v", run)
	}

	// The planner may spawn, but its profile does not let it answer.
	planner := r.control(t, "i-planner")
	spawned = must(t, planner, "spawn_session", map[string]any{"profile": engine.DefaultProfile, "prompt": asking})
	child = spawned["sessionId"].(string)
	waited = must(t, planner, "wait_for_runs", map[string]any{"timeoutSeconds": 30})
	pending = waited["runs"].([]any)[0].(map[string]any)["pendingInterrupts"].([]any)
	id = pending[0].(map[string]any)["interrupt"].(map[string]any)["id"].(string)
	refused(t, planner, "resolve_interrupt", map[string]any{"sessionId": child, "answers": []any{
		map[string]any{"interruptId": id, "payload": map[string]any{"optionId": "allow"}}}}, "FORBIDDEN")
	if fs := r.stream(t, r.resume(t, child, "r-user", allow(id))); textOf(fs) != "deployed" {
		t.Fatalf("an API client answering a child's interrupt: %q", textOf(fs))
	}
}

// TestChildrenEndWithTheirParent: however a parent ends, its children are
// closed.
func TestChildrenEndWithTheirParent(t *testing.T) {
	r := memoryReplica(t, nil)
	hang := script(fakeharness.Step{Say: "busy"}, fakeharness.Step{Hang: true})
	// A one-shot lead closes when its run ends.
	fs := r.stream(t, leadPrompt("e-lead", app.LeadProfile, map[string]any{"lifecycle": map[string]any{"idleTtlSeconds": 0}},
		callTool("spawn", "spawn_session", map[string]any{"profile": engine.DefaultProfile, "prompt": hang}),
		fakeharness.Step{Say: "leaving"},
	))
	child := decode(t, toolResult(t, fs, "spawn"))["sessionId"].(string)
	eventually(t, "the parent to close", func() bool { return r.get(t, "/v1/sessions/e-lead")["status"] == "closed" })
	eventually(t, "the child to close", func() bool { return r.get(t, "/v1/sessions/"+child)["status"] == "closed" })
	if run := r.get(t, "/v1/sessions/"+child)["latestRunId"]; run == nil {
		t.Fatal("the child has no run")
	}

	// A lead whose agent dies takes its children along.
	fs = r.stream(t, leadPrompt("e-lost", app.LeadProfile, nil,
		callTool("spawn", "spawn_session", map[string]any{"profile": engine.DefaultProfile, "prompt": hang}),
		fakeharness.Step{Crash: true},
	))
	child = decode(t, toolResult(t, fs, "spawn"))["sessionId"].(string)
	eventually(t, "the parent to fail", func() bool { return r.get(t, "/v1/sessions/e-lost")["status"] == "error" })
	eventually(t, "the child to close", func() bool { return r.get(t, "/v1/sessions/"+child)["status"] == "closed" })
}

// TestSpawnsAreCountedOneAtATime: concurrent spawns by one parent on two
// replicas never exceed maxChildren.
func TestSpawnsAreCountedOneAtATime(t *testing.T) {
	url, schema := pgtest.Schema(t)
	one := startReplica(t, url, schema, true, nil)
	two := startReplica(t, url, schema, true, nil)
	one.stream(t, leadPrompt("c-lead", app.LeadProfile, nil, fakeharness.Step{Say: "ready"}))
	token, err := one.app.Engine.ControlToken(context.Background(), "c-lead")
	if err != nil {
		t.Fatal(err)
	}
	hang := script(fakeharness.Step{Hang: true})
	results := make(chan bool, 8)
	for i := 0; i < 8; i++ {
		r := one
		if i%2 == 1 {
			r = two
		}
		go func() {
			_, failed := r.controlWith(t, token)("spawn_session", map[string]any{"profile": engine.DefaultProfile, "prompt": hang})
			results <- !failed
		}()
	}
	spawned := 0
	for i := 0; i < 8; i++ {
		if <-results {
			spawned++
		}
	}
	if kids := children(t, one, "c-lead"); spawned != 2 || len(kids) != 2 {
		t.Fatalf("%d spawns succeeded and the lead has %d children, want 2 and 2", spawned, len(kids))
	}
}
