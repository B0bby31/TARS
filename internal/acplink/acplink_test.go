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

func TestPermissionRequestsAreRefused(t *testing.T) {
	l, err := open(t, fakeharness.Options{ExpectCwd: "/workspace"}, acplink.Setup{Cwd: "/workspace"})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	said, sig := turn(t, l, fakeharness.Step{Permission: &fakeharness.PermissionStep{
		ToolCallID: "p1", Title: "Delete everything",
		OnAllow:  []fakeharness.Step{{Say: "allowed"}},
		OnReject: []fakeharness.Step{{Say: "rejected"}},
	}})
	if sig.End == nil || sig.End.Err != nil || sig.End.Cancelled || said != "rejected" {
		t.Fatalf("turn said %q and ended with %+v", said, sig)
	}
	// With no way to reject, the request is answered as cancelled.
	_, sig = turn(t, l, fakeharness.Step{Permission: &fakeharness.PermissionStep{
		ToolCallID: "p2", Title: "No way out",
		Options: []fakeharness.PermissionOption{{OptionID: "yes", Name: "Yes", Kind: "allow_once"}},
		OnAllow: []fakeharness.Step{{Say: "allowed"}},
	}})
	if sig.End == nil || !sig.End.Cancelled {
		t.Fatalf("turn ended with %+v", sig)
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
