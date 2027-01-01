package acplink_test

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/acplink"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/pkg/agui"
)

// open starts a fake harness on pipes and links to it.
func open(t *testing.T, opts fakeharness.Options, setup acplink.Setup) (*acplink.Link, error) {
	t.Helper()
	toHarness, clientOut := io.Pipe()
	clientIn, fromHarness := io.Pipe()
	closeAll := func() {
		for _, c := range []io.Closer{toHarness, clientOut, clientIn, fromHarness} {
			_ = c.Close()
		}
	}
	t.Cleanup(closeAll)
	opts.In, opts.Out = toHarness, fromHarness
	opts.Exit = func(int) { closeAll() }
	go func() { _ = fakeharness.Run(context.Background(), opts) }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return acplink.Open(ctx, acp.NewLineTransport(clientIn, clientOut, nil), setup)
}

// turn runs one prompt and returns the text the agent said and how it ended.
func turn(t *testing.T, l *acplink.Link, steps ...fakeharness.Step) (string, engine.Signal) {
	t.Helper()
	text := fakeharness.Script{Steps: steps}.Prompt("")
	msg := agui.Message{ID: "m", Role: "user", Content: agui.Text(text)}
	if err := l.StartTurn(context.Background(), engine.Turn{RunID: "r", Messages: []agui.Message{msg}}); err != nil {
		t.Fatal(err)
	}
	var said strings.Builder
	for {
		select {
		case sig := <-l.Signals():
			for _, ev := range sig.Events {
				if ev.Type == agui.EventTypeTextMessageContent {
					s, _ := agui.TextOf(ev.Delta)
					said.WriteString(s)
				}
			}
			if sig.End != nil || sig.Err != nil {
				return said.String(), sig
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the turn did not end")
		}
	}
}

// asked runs a turn that asks one question and answers it with reply. It
// returns the question, the event types seen before it, what the agent said
// afterwards and how the turn ended.
func asked(t *testing.T, l *acplink.Link, reply engine.Answer, step fakeharness.PermissionStep) (engine.Ask, []agui.EventType, string, engine.Signal) {
	t.Helper()
	text := fakeharness.Script{Steps: []fakeharness.Step{{Say: "thinking"}, {Permission: &step}}}.Prompt("")
	msg := agui.Message{ID: "m", Role: "user", Content: agui.Text(text)}
	if err := l.StartTurn(context.Background(), engine.Turn{RunID: "r", Messages: []agui.Message{msg}}); err != nil {
		t.Fatal(err)
	}
	var ask *engine.Ask
	var before []agui.EventType
	var said strings.Builder
	for {
		select {
		case sig := <-l.Signals():
			for _, ev := range sig.Events {
				if ask == nil || sig.Ask != nil {
					before = append(before, ev.Type)
				} else if ev.Type == agui.EventTypeTextMessageContent {
					s, _ := agui.TextOf(ev.Delta)
					said.WriteString(s)
				}
			}
			if sig.Ask != nil {
				ask = sig.Ask
				if err := l.Answer(context.Background(), ask.RequestID, reply); err != nil {
					t.Fatal(err)
				}
				if err := l.Answer(context.Background(), "no-such-request", reply); err == nil {
					t.Fatal("a question nobody asked was answered")
				}
			}
			if sig.End != nil || sig.Err != nil {
				if ask == nil {
					t.Fatal("the turn ended without asking")
				}
				return *ask, before, said.String(), sig
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the turn did not end")
		}
	}
}

func TestPermissionRequestsBecomeQuestions(t *testing.T) {
	l, err := open(t, fakeharness.Options{ExpectCwd: "/workspace"}, acplink.Setup{Cwd: "/workspace"})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	step := fakeharness.PermissionStep{
		ToolCallID: "p1", Title: "Delete everything", Input: json.RawMessage(`{"path":"/"}`),
		OnAllow:  []fakeharness.Step{{Say: "allowed"}},
		OnReject: []fakeharness.Step{{Say: "rejected"}},
	}
	ask, before, said, sig := asked(t, l, engine.Answer{Payload: json.RawMessage(`{"optionId":"allow"}`)}, step)
	if sig.End == nil || sig.End.Err != nil || sig.End.Cancelled || said != "allowed" {
		t.Fatalf("turn said %q and ended with %+v", said, sig)
	}
	// Everything open is closed before the question, the tool call included.
	want := []agui.EventType{
		agui.EventTypeTextMessageStart, agui.EventTypeTextMessageContent, agui.EventTypeTextMessageEnd,
		agui.EventTypeToolCallStart, agui.EventTypeToolCallArgs, agui.EventTypeToolCallEnd,
	}
	if len(before) != len(want) {
		t.Fatalf("events before the question: %v", before)
	}
	for i := range want {
		if before[i] != want[i] {
			t.Fatalf("events before the question: %v", before)
		}
	}
	in := ask.Interrupt
	schema, _ := json.Marshal(in.ResponseSchema)
	wantSchema := `{"additionalProperties":false,"properties":{"optionId":{"oneOf":[{"const":"allow","title":"Allow"},{"const":"reject","title":"Reject"}],"type":"string"}},"required":["optionId"],"type":"object"}`
	if in.Reason != "tool_approval" || in.Message != "Delete everything" || in.ToolCallID != "p1" || in.ID != "" || string(schema) != wantSchema {
		t.Fatalf("interrupt = %+v, schema %s", in, schema)
	}

	// Refusing uses the harness's own way of saying no.
	step.ToolCallID = "p2"
	if _, _, said, sig = asked(t, l, engine.Answer{Refused: true}, step); sig.End == nil || said != "rejected" {
		t.Fatalf("a refused question: %q %+v", said, sig)
	}
	// An answer outside the options is a refusal, never an approval.
	step.ToolCallID = "p3"
	if _, _, said, _ = asked(t, l, engine.Answer{Payload: json.RawMessage(`{"optionId":"sudo"}`)}, step); said != "rejected" {
		t.Fatalf("an answer outside the options: %q", said)
	}
	// Abandoning, or refusing with no way to say no, cancels.
	step.ToolCallID = "p4"
	if _, _, _, sig = asked(t, l, engine.Answer{Cancelled: true}, step); sig.End == nil || !sig.End.Cancelled {
		t.Fatalf("an abandoned question ended with %+v", sig)
	}
	step.ToolCallID, step.Options = "p5", []fakeharness.PermissionOption{{OptionID: "yes", Name: "Yes", Kind: "allow_once"}}
	if _, _, _, sig = asked(t, l, engine.Answer{Refused: true}, step); sig.End == nil || !sig.End.Cancelled {
		t.Fatalf("a refusal with no way out ended with %+v", sig)
	}
}

func TestSetupFailures(t *testing.T) {
	// The harness refuses a cwd other than its workspace.
	if _, err := open(t, fakeharness.Options{ExpectCwd: "/workspace"}, acplink.Setup{Cwd: "/elsewhere"}); err == nil || !strings.Contains(err.Error(), "session/new") {
		t.Fatalf("wrong cwd: %v", err)
	}
	// It is given the profile's MCP servers.
	servers := []acp.MCPServer{{Type: "http", Name: "hands", URL: "http://localhost:9000/mcp", Headers: []acp.NameValue{{Name: "Authorization", Value: "Bearer x"}}}}
	l, err := open(t, fakeharness.Options{ExpectLocalMCP: "hands"}, acplink.Setup{Cwd: "/workspace", MCPServers: servers})
	if err != nil {
		t.Fatalf("with MCP servers: %v", err)
	}
	l.Close()
	if _, err := open(t, fakeharness.Options{ExpectLocalMCP: "hands"}, acplink.Setup{Cwd: "/workspace"}); err == nil {
		t.Fatal("a session without the expected MCP server was accepted")
	}
}

func TestTurnFailureAndCrash(t *testing.T) {
	l, err := open(t, fakeharness.Options{}, acplink.Setup{Cwd: "/workspace"})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	_, sig := turn(t, l, fakeharness.Step{Say: "partial"}, fakeharness.Step{Fail: &fakeharness.RPCError{Code: -32000, Message: "the model is unavailable"}})
	if sig.End == nil || sig.End.Err == nil || sig.End.Err.Message != "the model is unavailable" {
		t.Fatalf("failed turn ended with %+v", sig)
	}
	// The failed turn's open message is left for the run's end to close.
	for _, ev := range sig.Events {
		if ev.Type == agui.EventTypeTextMessageEnd {
			t.Fatal("the link closed a message of a failed turn itself")
		}
	}
	_, sig = turn(t, l, fakeharness.Step{Crash: true})
	if sig.Err == nil {
		t.Fatalf("a crash ended the turn with %+v", sig)
	}
}

func TestStdioMCPServerShape(t *testing.T) {
	raw, _ := json.Marshal([]acp.MCPServer{{Name: "result", Command: "/bin/tool"}, {Type: "http", Name: "h", URL: "http://x"}})
	want := `[{"name":"result","command":"/bin/tool","args":[],"env":[]},{"type":"http","name":"h","url":"http://x","headers":[]}]`
	if string(raw) != want {
		t.Fatalf("MCP servers marshal as %s", raw)
	}
}

// TestSessionMetaIsSentAsGiven: a profile's _meta reaches session/new
// untouched, and is left out when there is none.
func TestSessionMetaIsSentAsGiven(t *testing.T) {
	for meta, want := range map[string]string{
		`{"claudeCode":{"options":{"tools":["Read"]}}}`: `"_meta":{"claudeCode":{"options":{"tools":["Read"]}}}`,
		"": "",
	} {
		toHarness, clientOut := io.Pipe()
		clientIn, fromHarness := io.Pipe()
		seen := make(chan string, 1)
		go func() {
			dec := json.NewDecoder(toHarness)
			for {
				var msg struct {
					ID     json.RawMessage `json:"id"`
					Method string          `json:"method"`
					Params json.RawMessage `json:"params"`
				}
				if dec.Decode(&msg) != nil {
					return
				}
				result := `{"protocolVersion":1,"agentCapabilities":{}}`
				if msg.Method == acp.MethodSessionNew {
					seen <- string(msg.Params)
					result = `{"sessionId":"s"}`
				}
				_, _ = io.WriteString(fromHarness, `{"jsonrpc":"2.0","id":`+string(msg.ID)+`,"result":`+result+"}\n")
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		l, err := acplink.Open(ctx, acp.NewLineTransport(clientIn, clientOut, nil), acplink.Setup{Cwd: "/w", Meta: json.RawMessage(meta)})
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		params := <-seen
		if want == "" && strings.Contains(params, "_meta") || !strings.Contains(params, want) {
			t.Errorf("session/new params %s; want %q", params, want)
		}
		l.Close()
		for _, c := range []io.Closer{toHarness, clientOut, clientIn, fromHarness} {
			_ = c.Close()
		}
	}
}

func TestModelSelection(t *testing.T) {
	runCase := func(t *testing.T, name string, loadSession bool, newResult string, setModelErr string, wantModel string, wantCalls []string, wantErr bool) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			toHarness, clientOut := io.Pipe()
			clientIn, fromHarness := io.Pipe()
			var calls []string
			go func() {
				dec := json.NewDecoder(toHarness)
				for {
					var msg struct {
						ID     json.RawMessage `json:"id"`
						Method string          `json:"method"`
						Params json.RawMessage `json:"params"`
					}
					if dec.Decode(&msg) != nil {
						return
					}
					calls = append(calls, msg.Method)
					switch msg.Method {
					case acp.MethodInitialize:
						capLoad := "false"
						if loadSession {
							capLoad = "true"
						}
						_, _ = io.WriteString(fromHarness, `{"jsonrpc":"2.0","id":`+string(msg.ID)+`,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":`+capLoad+`}}}`+"\n")
					case acp.MethodSessionNew:
						_, _ = io.WriteString(fromHarness, `{"jsonrpc":"2.0","id":`+string(msg.ID)+`,"result":`+newResult+"}\n")
					case acp.MethodSessionLoad:
						_, _ = io.WriteString(fromHarness, `{"jsonrpc":"2.0","id":`+string(msg.ID)+`,"result":{}}`+"\n")
					case acp.MethodSessionSetModel:
						if setModelErr != "" {
							_, _ = io.WriteString(fromHarness, `{"jsonrpc":"2.0","id":`+string(msg.ID)+`,"error":`+setModelErr+"}\n")
						} else {
							_, _ = io.WriteString(fromHarness, `{"jsonrpc":"2.0","id":`+string(msg.ID)+`,"result":{}}`+"\n")
						}
					case acp.MethodSessionSetConfigOption:
						_, _ = io.WriteString(fromHarness, `{"jsonrpc":"2.0","id":`+string(msg.ID)+`,"result":{}}`+"\n")
					}
				}
			}()
			setup := acplink.Setup{Cwd: "/w", Model: wantModel}
			if loadSession {
				setup.Rehydrate = json.RawMessage(`{"session":"old-sess"}`)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			l, err := acplink.Open(ctx, acp.NewLineTransport(clientIn, clientOut, nil), setup)
			cancel()
			if l != nil {
				l.Close()
			}
			for _, c := range []io.Closer{toHarness, clientOut, clientIn, fromHarness} {
				_ = c.Close()
			}
			if wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if strings.Join(calls, ",") != strings.Join(wantCalls, ",") {
				t.Fatalf("calls = %v, want %v", calls, wantCalls)
			}
		})
	}

	runCase(t, "set_model", false, `{"sessionId":"s1"}`, "", "claude-opus-4",
		[]string{acp.MethodInitialize, acp.MethodSessionNew, acp.MethodSessionSetModel}, false)
	runCase(t, "fallback_to_set_config_option", false,
		`{"sessionId":"s1","configOptions":[{"id":"llm_model","category":"model","currentValue":"old"}]}`,
		`{"code":-32601,"message":"method not found"}`, "gemini-2.5-pro",
		[]string{acp.MethodInitialize, acp.MethodSessionNew, acp.MethodSessionSetModel, acp.MethodSessionSetConfigOption}, false)
	runCase(t, "skip_when_current_model_matches", false,
		`{"sessionId":"s1","models":{"currentModelId":"claude-sonnet-4"}}`, "", "claude-sonnet-4",
		[]string{acp.MethodInitialize, acp.MethodSessionNew}, false)
	runCase(t, "skip_when_config_current_matches", false,
		`{"sessionId":"s1","configOptions":[{"id":"model","category":"model","currentValue":"gemini-2.5-pro"}]}`, "", "gemini-2.5-pro",
		[]string{acp.MethodInitialize, acp.MethodSessionNew}, false)
	runCase(t, "set_model_error_propagates", false, `{"sessionId":"s1"}`,
		`{"code":-32602,"message":"unknown model"}`, "bad-model",
		[]string{acp.MethodInitialize, acp.MethodSessionNew, acp.MethodSessionSetModel}, true)
	runCase(t, "rehydrate_session_load_applies_model", true, `{}`, "", "claude-opus-4",
		[]string{acp.MethodInitialize, acp.MethodSessionLoad, acp.MethodSessionSetModel}, false)
}
