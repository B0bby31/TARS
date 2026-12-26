package acplink_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/acplink"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/pkg/agui"
)

// rpc is one JSON-RPC message as a hand-driven agent sees it.
type rpc struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *acp.Error      `json:"error"`
}

// agent is an ACP agent a test drives by hand. It answers the handshake
// itself and hands everything else to the test.
type agent struct {
	t *testing.T
	// lines are written to the link in order, by a goroutine of their own:
	// the link reads its next message only once the test has taken the
	// signal the one before led to.
	lines chan string
	got   chan rpc
	// initialize and session are what the handshake was sent.
	initialize, session rpc
}

const plainCaps = `{"protocolVersion":1,"agentCapabilities":{}}`

// drive links to a hand-driven agent that answers initialize with init and
// session/new with created, each the members of a JSON-RPC answer.
func drive(t *testing.T, init, created string, setup acplink.Setup) (*acplink.Link, *agent, error) {
	t.Helper()
	toAgent, clientOut := io.Pipe()
	clientIn, fromAgent := io.Pipe()
	t.Cleanup(func() {
		for _, c := range []io.Closer{toAgent, clientOut, clientIn, fromAgent} {
			_ = c.Close()
		}
	})
	a := &agent{t: t, lines: make(chan string, 64), got: make(chan rpc, 64)}
	go func() {
		for line := range a.lines {
			if _, err := io.WriteString(fromAgent, line+"\n"); err != nil {
				return
			}
		}
	}()
	ready := make(chan struct{})
	go func() {
		dec := json.NewDecoder(toAgent)
		for {
			var msg rpc
			if dec.Decode(&msg) != nil {
				return
			}
			switch msg.Method {
			case acp.MethodInitialize:
				a.initialize = msg
				a.say(`{"jsonrpc":"2.0","id":%s,%s}`, msg.ID, init)
			case acp.MethodSessionNew:
				a.session = msg
				a.say(`{"jsonrpc":"2.0","id":%s,%s}`, msg.ID, created)
				close(ready)
			default:
				a.got <- msg
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	l, err := acplink.Open(ctx, acp.NewLineTransport(clientIn, clientOut, nil), setup)
	if err == nil {
		<-ready
		t.Cleanup(l.Close)
	}
	return l, a, err
}

func (a *agent) say(format string, args ...any) {
	a.lines <- fmt.Sprintf(format, args...)
}

// next returns the next message the link sent after the handshake.
func (a *agent) next() rpc {
	a.t.Helper()
	select {
	case msg := <-a.got:
		return msg
	case <-time.After(5 * time.Second):
		a.t.Fatal("the link sent nothing")
		return rpc{}
	}
}

// quiet fails the test if the link sends anything for a moment.
func (a *agent) quiet() {
	a.t.Helper()
	select {
	case msg := <-a.got:
		a.t.Fatalf("the link also sent %s %s %s", msg.Method, msg.ID, msg.Result)
	case <-time.After(100 * time.Millisecond):
	}
}

// prompt starts a turn and returns the request the agent got for it.
func (a *agent) prompt(l *acplink.Link, run string) rpc {
	a.t.Helper()
	msg := agui.Message{ID: "m-" + run, Role: "user", Content: agui.Text("go")}
	if err := l.StartTurn(context.Background(), engine.Turn{RunID: run, Messages: []agui.Message{msg}}); err != nil {
		a.t.Fatal(err)
	}
	req := a.next()
	if req.Method != acp.MethodSessionPrompt {
		a.t.Fatalf("the agent got %s, want a prompt", req.Method)
	}
	return req
}

func signal(t *testing.T, l *acplink.Link) engine.Signal {
	t.Helper()
	select {
	case sig := <-l.Signals():
		return sig
	case <-time.After(5 * time.Second):
		t.Fatal("the link said nothing")
		return engine.Signal{}
	}
}

const created = `"result":{"sessionId":"s"}`

func question(id int, call, input string, options string) string {
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"session/request_permission","params":{"sessionId":"s","toolCall":{"toolCallId":%q,"title":"Run","rawInput":%s},"options":%s}}`,
		id, call, input, options)
}

const yesNo = `[{"optionId":"allow","name":"Allow","kind":"allow_once"},{"optionId":"reject","name":"Reject","kind":"reject_once"}]`

// TestConcurrentQuestionsKeepTheirArguments: two tool calls are announced
// and each asks for permission. The question about the first must not settle
// the arguments of the second, whose own question brings them. Abandoning
// the turn then answers both as cancelled, asks the agent to stop, and
// leaves the link free for the next turn once the agent has.
func TestConcurrentQuestionsKeepTheirArguments(t *testing.T) {
	l, a, err := drive(t, `"result":`+plainCaps, created, acplink.Setup{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	turn := a.prompt(l, "r1")
	for _, call := range []string{"tc1", "tc2"} {
		a.say(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"tool_call","toolCallId":%q,"title":"Run","status":"pending","rawInput":{}}}}`, call)
	}
	a.say("%s", question(1, "tc1", `{"cmd":"one"}`, yesNo))
	a.say("%s", question(2, "tc2", `{"cmd":"two"}`, yesNo))
	args := map[string]string{}
	asks := 0
	for asks < 2 {
		sig := signal(t, l)
		for _, ev := range sig.Events {
			if ev.Type == agui.EventTypeToolCallArgs {
				text, _ := agui.TextOf(ev.Delta)
				args[ev.ToolCallID] += text
			}
		}
		if sig.Ask != nil {
			asks++
		}
	}
	if args["tc1"] != `{"cmd":"one"}` || args["tc2"] != `{"cmd":"two"}` {
		t.Fatalf("the calls' arguments are %v", args)
	}

	// The engine gives the turn up without having answered.
	if err := l.StartTurn(context.Background(), engine.Turn{RunID: "r2", Messages: []agui.Message{{ID: "m", Role: "user", Content: agui.Text("next")}}}); err == nil {
		t.Fatal("a second turn was started over the first")
	}
	if err := l.Abandon(context.Background()); err != nil {
		t.Fatal(err)
	}
	cancelled, stopped := 0, false
	for i := 0; i < 3; i++ {
		switch msg := a.next(); {
		case msg.Method == acp.MethodSessionCancel:
			stopped = true
		case strings.Contains(string(msg.Result), `"outcome":"cancelled"`):
			cancelled++
		default:
			t.Fatalf("abandoning sent %s %s", msg.Method, msg.Result)
		}
	}
	if !stopped || cancelled != 2 {
		t.Fatalf("abandoning cancelled %d questions; asked the agent to stop: %v", cancelled, stopped)
	}
	// A second time says nothing twice to the questions.
	if err := l.Abandon(context.Background()); err != nil {
		t.Fatal(err)
	}
	if msg := a.next(); msg.Method != acp.MethodSessionCancel {
		t.Fatalf("abandoning again sent %s %s", msg.Method, msg.Result)
	}
	a.quiet()
	a.say(`{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"cancelled"}}`, turn.ID)
	if sig := signal(t, l); sig.End == nil || !sig.End.Cancelled {
		t.Fatalf("the abandoned turn ended with %+v", sig)
	}
	a.prompt(l, "r2")
}

// TestQuestionsThatCannotBeAsked: a permission request that is malformed or
// offers nothing to choose is refused as invalid, and one for another
// session is refused without being remembered.
func TestQuestionsThatCannotBeAsked(t *testing.T) {
	l, a, err := drive(t, `"result":`+plainCaps, created, acplink.Setup{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	turn := a.prompt(l, "r1")
	a.say(`{"jsonrpc":"2.0","id":1,"method":"session/request_permission","params":"nonsense"}`)
	if msg := a.next(); msg.Error == nil || msg.Error.Code != acp.CodeInvalidParams || string(msg.ID) != "1" {
		t.Fatalf("a malformed request was answered with %+v %s", msg.Error, msg.Result)
	}
	a.say("%s", question(2, "tc1", `{}`, `[]`))
	if msg := a.next(); msg.Error == nil || msg.Error.Code != acp.CodeInvalidParams || string(msg.ID) != "2" {
		t.Fatalf("a request without options was answered with %+v %s", msg.Error, msg.Result)
	}
	a.say("%s", strings.Replace(question(3, "tc1", `{}`, yesNo), `"sessionId":"s"`, `"sessionId":"other"`, 1))
	if msg := a.next(); string(msg.ID) != "3" || !strings.Contains(string(msg.Result), `"optionId":"reject"`) {
		t.Fatalf("a request for another session was answered with %s %+v", msg.Result, msg.Error)
	}
	// None of them became a question, and none is left to be answered.
	if err := l.Abandon(context.Background()); err != nil {
		t.Fatal(err)
	}
	if msg := a.next(); msg.Method != acp.MethodSessionCancel {
		t.Fatalf("abandoning sent %s %s", msg.Method, msg.Result)
	}
	a.quiet()
	a.say(`{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"cancelled"}}`, turn.ID)
	if sig := signal(t, l); sig.End == nil || sig.Ask != nil {
		t.Fatalf("the first signal of the turn is %+v", sig)
	}
}

// TestStopReasons: only end_turn is a turn that succeeded.
func TestStopReasons(t *testing.T) {
	l, err := open(t, fakeharness.Options{}, acplink.Setup{Cwd: "/workspace"})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for stop, want := range map[string]string{
		acp.StopRefusal: "refused", acp.StopMaxTokens: "limit of tokens", acp.StopMaxTurnRequests: "limit of model requests", "novel": `"novel"`,
	} {
		_, sig := turn(t, l, fakeharness.Step{Say: "partly"}, fakeharness.Step{Stop: stop})
		if sig.End == nil || sig.End.Cancelled || sig.End.Err == nil || !strings.Contains(sig.End.Err.Message, want) {
			t.Errorf("a turn that stopped with %s ended with %+v", stop, sig.End)
		}
	}
	if _, sig := turn(t, l, fakeharness.Step{Say: "all of it"}); sig.End == nil || sig.End.Err != nil || sig.End.Cancelled {
		t.Errorf("a turn that ended normally ended with %+v", sig.End)
	}
}

// TestRefusedPromptKeepsTheSeed: a harness forgets the prompt it refuses,
// and with it the conversation that was put ahead of it. The next prompt
// carries that again; one that is taken ends it.
func TestRefusedPromptKeepsTheSeed(t *testing.T) {
	setup := acplink.Setup{Cwd: "/w", Rehydrate: json.RawMessage(`{"session":"gone"}`), Seed: "what was said"}
	l, a, err := drive(t, `"result":`+plainCaps, created, setup)
	if err != nil {
		t.Fatal(err)
	}
	for i, tc := range []struct {
		stop   string
		seeded bool
	}{{acp.StopRefusal, true}, {acp.StopEndTurn, true}, {acp.StopEndTurn, false}} {
		req := a.prompt(l, fmt.Sprintf("r%d", i))
		if got := strings.Contains(string(req.Params), "what was said"); got != tc.seeded {
			t.Fatalf("prompt %d carries the seed: %v, want %v", i, got, tc.seeded)
		}
		a.say(`{"jsonrpc":"2.0","id":%s,"result":{"stopReason":%q}}`, req.ID, tc.stop)
		if sig := signal(t, l); sig.End == nil {
			t.Fatalf("prompt %d ended with %+v", i, sig)
		}
	}
}

// TestUsageIsThePerTurnShare: a harness reports the running total of its
// session; each turn is charged what it added.
func TestUsageIsThePerTurnShare(t *testing.T) {
	l, err := open(t, fakeharness.Options{}, acplink.Setup{Cwd: "/workspace"})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	used := func(run string, total fakeharness.Usage) agui.TokenUsage {
		t.Helper()
		text := fakeharness.Script{Steps: []fakeharness.Step{{Usage: &total}, {Say: "ok"}}}.Prompt(run)
		msg := agui.Message{ID: "m-" + run, Role: "user", Content: agui.Text(text)}
		if err := l.StartTurn(context.Background(), engine.Turn{RunID: run, Messages: []agui.Message{msg}}); err != nil {
			t.Fatal(err)
		}
		var usage []agui.TokenUsage
		for {
			sig := signal(t, l)
			if sig.Usage != nil {
				usage = sig.Usage
			}
			if sig.End != nil {
				if len(usage) != 1 {
					t.Fatalf("run %s reported usage %+v", run, usage)
				}
				return usage[0]
			}
		}
	}
	first := used("r1", fakeharness.Usage{Model: "m", InputTokens: 100, OutputTokens: 20})
	second := used("r2", fakeharness.Usage{Model: "m", InputTokens: 250, OutputTokens: 30})
	if *first.InputTokens != 100 || *first.OutputTokens != 20 || *first.TotalTokens != 120 {
		t.Errorf("the first turn used %d+%d=%d", *first.InputTokens, *first.OutputTokens, *first.TotalTokens)
	}
	if *second.InputTokens != 150 || *second.OutputTokens != 10 || *second.TotalTokens != 160 {
		t.Errorf("the second turn used %d+%d=%d of a total of 250+30", *second.InputTokens, *second.OutputTokens, *second.TotalTokens)
	}
}

// TestUsageOnThePromptResponse: a harness that counts a turn itself, as
// claude-agent-acp does on the answer to the prompt, is taken at its word.
func TestUsageOnThePromptResponse(t *testing.T) {
	l, a, err := drive(t, `"result":`+plainCaps, created, acplink.Setup{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	for i, in := range []int64{100, 40} {
		req := a.prompt(l, fmt.Sprintf("r%d", i))
		a.say(`{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn","usage":{"inputTokens":%d,"outputTokens":5}}}`, req.ID, in)
		sig := signal(t, l)
		if sig.End == nil || len(sig.Usage) != 1 || sig.Usage[0].InputTokens == nil || *sig.Usage[0].InputTokens != in {
			t.Fatalf("turn %d ended with usage %+v", i, sig.Usage)
		}
	}
}

// TestHandshake: the client names its version, offers a harness only the
// MCP servers it takes, and says what a harness that wants a login offers.
func TestHandshake(t *testing.T) {
	_, a, err := drive(t, `"result":`+plainCaps, created, acplink.Setup{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	var init acp.InitializeRequest
	if err := json.Unmarshal(a.initialize.Params, &init); err != nil || init.ClientInfo == nil || init.ClientInfo.Version == "" {
		t.Fatalf("initialize carries the client %+v (%s)", init.ClientInfo, a.initialize.Params)
	}
	if !strings.HasPrefix(string(a.session.ID), `"tars-session-new:`) {
		t.Fatalf("session/new was sent under %s", a.session.ID)
	}

	remote := func(typ string) acplink.Setup {
		return acplink.Setup{Cwd: "/w", MCPServers: []acp.MCPServer{{Name: "tool", Command: "/bin/tool"}, {Type: typ, Name: "hands", URL: "http://localhost/mcp"}}}
	}
	for _, typ := range []string{"http", "sse"} {
		if _, _, err := drive(t, `"result":`+plainCaps, created, remote(typ)); err == nil || !strings.Contains(err.Error(), `"hands"`) {
			t.Errorf("a harness that takes no %s servers was given one: %v", typ, err)
		}
	}
	both := `"result":{"protocolVersion":1,"agentCapabilities":{"mcpCapabilities":{"http":true,"sse":true}}}`
	for _, typ := range []string{"http", "sse"} {
		if _, _, err := drive(t, both, created, remote(typ)); err != nil {
			t.Errorf("a harness that takes %s servers: %v", typ, err)
		}
	}

	login := `"result":{"protocolVersion":1,"agentCapabilities":{},"authMethods":[{"id":"oauth-personal","name":"Log in"}]}`
	_, _, err = drive(t, login, `"error":{"code":-32000,"message":"Authentication required"}`, acplink.Setup{Cwd: "/w"})
	if err == nil || !strings.HasPrefix(err.Error(), "session/new:") || !strings.Contains(err.Error(), "Authentication required") || !strings.Contains(err.Error(), "oauth-personal") {
		t.Errorf("a harness that wants a login: %v", err)
	}
}

// replay is a relay's connection as a link sees it: frames the relay sends
// again, numbered, and a record of what the link wrote.
type replay struct {
	frames chan json.RawMessage
	sent   chan json.RawMessage
	seq    atomic.Int64
	closed chan struct{}
}

func (r *replay) Send(msg json.RawMessage) error { r.sent <- msg; return nil }
func (r *replay) Recv() (json.RawMessage, error) {
	select {
	case msg := <-r.frames:
		r.seq.Add(1)
		return msg, nil
	case <-r.closed:
		return nil, errors.New("closed")
	}
}
func (r *replay) Close() error       { close(r.closed); return nil }
func (r *replay) Seq() int64         { return r.seq.Load() }
func (r *replay) Ack(int64)          {}
func (r *replay) Detach()            { _ = r.Close() }
func (r *replay) Dropped(error) bool { return true }

// TestResumeFromBeforeTheTurn: a link is resumed from a checkpoint taken
// before the last worker started a turn, and the relay sends again all the
// agent did in that turn: output, a question, the end. None of it may be
// taken before the engine has started the turn again, or it is lost for good:
// the relay forwards a prompt once, and the agent says nothing twice.
func TestResumeFromBeforeTheTurn(t *testing.T) {
	r := &replay{frames: make(chan json.RawMessage, 8), sent: make(chan json.RawMessage, 8), closed: make(chan struct{})}
	r.seq.Store(2)
	r.frames <- json.RawMessage(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hello"}}}}`)
	r.frames <- json.RawMessage(question(1, "tc1", `{"cmd":"one"}`, yesNo))
	r.frames <- json.RawMessage(`{"jsonrpc":"2.0","id":"tars-prompt:r1","result":{"stopReason":"end_turn"}}`)
	l, err := acplink.Resume(r, engine.Checkpoint{Seq: 2, State: json.RawMessage(`{"session":"s"}`)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	// The worker reads the session and its run before it gets to the link.
	time.Sleep(100 * time.Millisecond)
	if n := len(r.frames); n != 3 {
		t.Fatalf("the link took %d of the relay's frames before it was asked for any", 3-n)
	}
	msg := agui.Message{ID: "m", Role: "user", Content: agui.Text("go")}
	if err := l.StartTurn(context.Background(), engine.Turn{RunID: "r1", Messages: []agui.Message{msg}}); err != nil {
		t.Fatal(err)
	}
	if sent := <-r.sent; !strings.Contains(string(sent), `"id":"tars-prompt:r1"`) {
		t.Fatalf("the turn was started again with %s", sent)
	}
	var said string
	var ask *engine.Ask
	var end *engine.TurnEnd
	for end == nil {
		sig := signal(t, l)
		for _, ev := range sig.Events {
			if ev.Type == agui.EventTypeTextMessageContent {
				text, _ := agui.TextOf(ev.Delta)
				said += text
			}
		}
		if sig.Ask != nil {
			ask = sig.Ask
			if sig.Seq != 4 {
				t.Fatalf("the question is at %d in the relay's numbering, want 4", sig.Seq)
			}
		}
		end = sig.End
	}
	if said != "hello" || ask == nil || ask.RequestID != "1" || end.Err != nil {
		t.Fatalf("the turn said %q, asked %+v and ended with %+v", said, ask, end)
	}
	select {
	case sent := <-r.sent:
		t.Fatalf("the link answered a question nobody had seen: %s", sent)
	default:
	}
}

// TestSeed: the conversation a harness is handed is bounded, keeps its end,
// and includes the text of messages made of parts.
func TestSeed(t *testing.T) {
	parts := json.RawMessage(`[{"type":"text","text":"look at this"},{"type":"image","source":{"type":"url","value":"https://example.com/a.png"}}]`)
	seed := acplink.Seed([]agui.Message{
		{Role: "user", Content: parts},
		{Role: "tool", Content: agui.Text("not a turn of the conversation")},
		{Role: "assistant", Content: agui.Text("I see a cat.")},
	})
	want := acplink.SeedPreamble + "\n\n[user]\nlook at this\n[image]\n\n[assistant]\nI see a cat.\n\nThe conversation continues with the next message."
	if seed != want {
		t.Fatalf("seed:\n%s\nwant:\n%s", seed, want)
	}
	if got := acplink.Seed([]agui.Message{{Role: "tool", Content: agui.Text("x")}}); got != "" {
		t.Fatalf("a conversation with nothing to hand over seeds %q", got)
	}

	// A long conversation loses its beginning, never its end.
	var long []agui.Message
	for i := 0; i < 400; i++ {
		long = append(long, agui.Message{Role: "user", Content: agui.Text(fmt.Sprintf("message %d %s", i, strings.Repeat("é", 1000)))})
	}
	seed = acplink.Seed(long)
	if len(seed) > acplink.MaxSeed+1024 {
		t.Fatalf("the seed is %d bytes, over the limit of %d", len(seed), acplink.MaxSeed)
	}
	if !strings.Contains(seed, "message 399 ") || strings.Contains(seed, "message 0 ") || !strings.Contains(seed, acplink.SeedOmission) {
		t.Fatal("the seed of a long conversation does not keep its end and say that the beginning is left out")
	}
	// One message longer than everything allowed is cut at its start.
	seed = acplink.Seed([]agui.Message{{Role: "user", Content: agui.Text("begin " + strings.Repeat("é", acplink.MaxSeed) + " end")}})
	if len(seed) > acplink.MaxSeed+1024 || !strings.Contains(seed, " end") || strings.Contains(seed, "begin ") || !strings.Contains(seed, acplink.SeedOmission) {
		t.Fatalf("the seed of one long message is %d bytes", len(seed))
	}
	if strings.ContainsRune(seed, '�') {
		t.Fatal("the seed was cut inside a character")
	}
}

// relayed opens a link over a relay's connection to an agent that answers
// the handshake: session/load with load, the members of a JSON-RPC answer,
// and session/new with a session named s. What else the link sends is left
// in the connection's record.
func relayed(t *testing.T, setup acplink.Setup, load string) (*acplink.Link, *replay) {
	t.Helper()
	r := &replay{frames: make(chan json.RawMessage, 16), sent: make(chan json.RawMessage, 16), closed: make(chan struct{})}
	rest := make(chan json.RawMessage, 16)
	go func() {
		for {
			select {
			case raw := <-r.sent:
				var msg rpc
				_ = json.Unmarshal(raw, &msg)
				switch msg.Method {
				case acp.MethodInitialize:
					r.frames <- json.RawMessage(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}`, msg.ID))
				case acp.MethodSessionLoad:
					r.frames <- json.RawMessage(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,%s}`, msg.ID, load))
				case acp.MethodSessionNew:
					r.frames <- json.RawMessage(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,%s}`, msg.ID, created))
				default:
					rest <- raw
				}
			case <-r.closed:
				return
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	l, err := acplink.Open(ctx, r, setup)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Close)
	return l, r
}

// spend runs a turn in which the agent reports the totals given, one after
// the other, and returns what the turn was charged and the link's
// checkpoint after it.
func spend(t *testing.T, l *acplink.Link, r *replay, run string, totals ...int64) (int64, json.RawMessage) {
	t.Helper()
	msg := agui.Message{ID: "m-" + run, Role: "user", Content: agui.Text("go")}
	if err := l.StartTurn(context.Background(), engine.Turn{RunID: run, Messages: []agui.Message{msg}}); err != nil {
		t.Fatal(err)
	}
	var charged int64 = -1
	for _, total := range totals {
		r.frames <- json.RawMessage(fmt.Sprintf(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"usage_update","used":1,"size":2,"cumulativeUsage":{"inputTokens":%d,"outputTokens":0,"totalTokens":%d}}}}`, total, total))
		sig := signal(t, l)
		if len(sig.Usage) != 1 || sig.Usage[0].InputTokens == nil {
			t.Fatalf("run %s: a total of %d was reported as %+v", run, total, sig.Usage)
		}
		charged = *sig.Usage[0].InputTokens
	}
	r.frames <- json.RawMessage(fmt.Sprintf(`{"jsonrpc":"2.0","id":"tars-prompt:%s","result":{"stopReason":"end_turn"}}`, run))
	sig := signal(t, l)
	if sig.End == nil || len(sig.State) == 0 {
		t.Fatalf("run %s ended with %+v", run, sig)
	}
	return charged, sig.State
}

// TestUsageAfterLoad: a harness that loads the session it had goes on
// counting from the total it had, and so does the link that is set up from
// the state of the one before: a turn is charged what it added. A harness
// that could not load the session starts a new one, which is counted from
// nothing.
func TestUsageAfterLoad(t *testing.T) {
	first, r := relayed(t, acplink.Setup{Cwd: "/w"}, "")
	charged, asleep := spend(t, first, r, "r1", 60, 100)
	if charged != 100 {
		t.Fatalf("the first turn was charged %d of 100", charged)
	}
	loaded := `"result":{}`

	// The total goes on.
	l, r := relayed(t, acplink.Setup{Cwd: "/w", Rehydrate: asleep}, loaded)
	if !l.Loaded {
		t.Fatal("the session was not loaded")
	}
	charged, state := spend(t, l, r, "r2", 130)
	if charged != 30 {
		t.Errorf("the turn after the load was charged %d, want the 30 it added to 100", charged)
	}
	if charged, _ = spend(t, l, r, "r3", 150); charged != 20 {
		t.Errorf("the turn after that was charged %d, want 20", charged)
	}
	// And goes on from a second sleep.
	l, r = relayed(t, acplink.Setup{Cwd: "/w", Rehydrate: state}, loaded)
	if charged, _ = spend(t, l, r, "r4", 135); charged != 5 {
		t.Errorf("the turn after a second load was charged %d, want 5", charged)
	}

	// The harness loads the session and begins its total again.
	l, r = relayed(t, acplink.Setup{Cwd: "/w", Rehydrate: asleep}, loaded)
	if charged, _ = spend(t, l, r, "r2", 20, 45); charged != 45 {
		t.Errorf("a turn under a total begun again was charged %d, want 45", charged)
	}

	// The harness has lost the session: the new one owes nothing to the old
	// total, whether it counts higher or lower.
	for _, total := range []int64{130, 20} {
		l, r = relayed(t, acplink.Setup{Cwd: "/w", Rehydrate: asleep}, `"error":{"code":-32002,"message":"session not found"}`)
		if l.Loaded {
			t.Fatal("a session that was not there counts as loaded")
		}
		if charged, _ = spend(t, l, r, "r2", total); charged != total {
			t.Errorf("the first turn of a new session was charged %d of %d", charged, total)
		}
	}
}
