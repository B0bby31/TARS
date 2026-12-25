package fakeharness

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// peer is a minimal ACP client over pipes.
type peer struct {
	t       *testing.T
	in      io.WriteCloser
	lines   chan rpcMessage
	nextID  int
	exited  chan int
	done    chan error
	mu      sync.Mutex
	updates []map[string]any
}

func start(t *testing.T, opts Options) *peer {
	t.Helper()
	toHarness, in := io.Pipe()
	out, fromHarness := io.Pipe()
	p := &peer{t: t, in: in, lines: make(chan rpcMessage, 4096), exited: make(chan int, 1), done: make(chan error, 1)}
	opts.In, opts.Out = toHarness, fromHarness
	opts.Exit = func(code int) {
		p.exited <- code
		_ = fromHarness.Close()
		_ = toHarness.Close()
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		p.done <- Run(ctx, opts)
		_ = fromHarness.Close()
	}()
	go func() {
		defer close(p.lines)
		scanner := bufio.NewScanner(out)
		scanner.Buffer(make([]byte, 1024*1024), 16*1024*1024)
		for scanner.Scan() {
			var msg rpcMessage
			if err := json.Unmarshal(scanner.Bytes(), &msg); err != nil {
				t.Errorf("harness wrote invalid JSON: %v", err)
				return
			}
			p.lines <- msg
		}
	}()
	t.Cleanup(func() {
		cancel()
		_ = in.Close()
	})
	return p
}

func (p *peer) write(msg map[string]any) {
	msg["jsonrpc"] = "2.0"
	raw, _ := json.Marshal(msg)
	if _, err := p.in.Write(append(raw, '\n')); err != nil {
		p.t.Fatalf("write: %v", err)
	}
}

func (p *peer) request(method string, params any) int {
	p.nextID++
	p.write(map[string]any{"id": p.nextID, "method": method, "params": params})
	return p.nextID
}

// next returns the next message, failing the test after a timeout.
func (p *peer) next() rpcMessage {
	p.t.Helper()
	select {
	case msg, ok := <-p.lines:
		if !ok {
			p.t.Fatal("harness closed its output")
		}
		return msg
	case <-time.After(10 * time.Second):
		p.t.Fatal("timed out waiting for the harness")
		return rpcMessage{}
	}
}

// await collects session updates until the response to id arrives. Requests
// from the harness are passed to onRequest.
func (p *peer) await(id int, onRequest func(rpcMessage)) rpcMessage {
	p.t.Helper()
	for {
		msg := p.next()
		switch {
		case msg.Method == "session/update":
			var params struct {
				Update map[string]any `json:"update"`
			}
			_ = json.Unmarshal(msg.Params, &params)
			p.mu.Lock()
			p.updates = append(p.updates, params.Update)
			p.mu.Unlock()
		case msg.Method != "":
			if onRequest == nil {
				p.t.Fatalf("unexpected request %s", msg.Method)
			}
			onRequest(msg)
		case msg.ID != nil && string(*msg.ID) == fmt.Sprint(id):
			return msg
		}
	}
}

func (p *peer) call(method string, params any) rpcMessage {
	p.t.Helper()
	return p.await(p.request(method, params), nil)
}

func (p *peer) kinds() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, u := range p.updates {
		out = append(out, fmt.Sprint(u["sessionUpdate"]))
	}
	return out
}

func (p *peer) handshake(cwd string, servers []any) string {
	p.t.Helper()
	if servers == nil {
		servers = []any{}
	}
	if res := p.call("initialize", map[string]any{"protocolVersion": 1, "clientCapabilities": map[string]any{}}); res.Error != nil {
		p.t.Fatalf("initialize: %v", res.Error)
	}
	res := p.call("session/new", map[string]any{"cwd": cwd, "mcpServers": servers})
	if res.Error != nil {
		p.t.Fatalf("session/new: %v", res.Error)
	}
	var out struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(res.Result, &out)
	return out.SessionID
}

func promptParams(sessionID string, texts ...string) map[string]any {
	var blocks []any
	for _, text := range texts {
		blocks = append(blocks, map[string]any{"type": "text", "text": text})
	}
	return map[string]any{"sessionId": sessionID, "prompt": blocks}
}

func stopReason(t *testing.T, res rpcMessage) string {
	t.Helper()
	if res.Error != nil {
		t.Fatalf("prompt failed: %v", res.Error)
	}
	var out struct {
		StopReason string `json:"stopReason"`
	}
	_ = json.Unmarshal(res.Result, &out)
	return out.StopReason
}

func TestScriptedExchangeOverPipes(t *testing.T) {
	p := start(t, Options{ExpectCwd: "/workspace"})
	sid := p.handshake("/workspace", nil)

	script := Script{Steps: []Step{
		{Think: "considering"},
		{Say: "Hello, world", Chunks: 3},
		{Plan: []PlanEntry{{Content: "do it", Priority: "high", Status: "pending"}}},
		{Tool: &ToolStep{ID: "tc1", Title: "Read file", Kind: "read", Input: json.RawMessage(`{"path":"a.txt"}`), Output: "contents"}},
		{Usage: &Usage{Model: "fake-1", InputTokens: 10, OutputTokens: 5}},
		{Say: " Done."},
	}}
	res := p.call("session/prompt", promptParams(sid, script.Prompt("please")))
	if got := stopReason(t, res); got != "end_turn" {
		t.Fatalf("stop reason %q", got)
	}
	want := "agent_thought_chunk agent_message_chunk agent_message_chunk agent_message_chunk plan tool_call tool_call_update tool_call_update usage_update agent_message_chunk"
	if got := strings.Join(p.kinds(), " "); got != want {
		t.Fatalf("updates:\n got %s\nwant %s", got, want)
	}

	// A prompt without a script is echoed.
	p.updates = nil
	if got := stopReason(t, p.call("session/prompt", promptParams(sid, "plain"))); got != "end_turn" {
		t.Fatalf("stop reason %q", got)
	}
	content := p.updates[0]["content"].(map[string]any)
	if content["text"] != "echo: plain" {
		t.Fatalf("echo: %v", content)
	}
}

func TestPermissionBranchesAndMeanwhile(t *testing.T) {
	for _, tc := range []struct{ option, want string }{{"allow", "allowed"}, {"reject", "rejected"}} {
		p := start(t, Options{})
		sid := p.handshake("/w", nil)
		script := Script{Steps: []Step{{Permission: &PermissionStep{
			ToolCallID: "tc9", Title: "Merge PR", Kind: "execute",
			Meanwhile: []Step{{Say: "waiting"}},
			OnAllow:   []Step{{Say: "allowed"}},
			OnReject:  []Step{{Say: "rejected"}},
		}}}}
		asked := false
		res := p.await(p.request("session/prompt", promptParams(sid, script.Encode())), func(req rpcMessage) {
			if req.Method != "session/request_permission" {
				t.Fatalf("unexpected %s", req.Method)
			}
			asked = true
			// The update sent while waiting arrives before the answer is given.
			time.Sleep(50 * time.Millisecond)
			p.write(map[string]any{"id": req.ID, "result": map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": tc.option}}})
		})
		if stopReason(t, res) != "end_turn" || !asked {
			t.Fatalf("permission flow did not complete")
		}
		kinds := strings.Join(p.kinds(), " ")
		if kinds != "tool_call agent_message_chunk agent_message_chunk" {
			t.Fatalf("updates: %s", kinds)
		}
		last := p.updates[len(p.updates)-1]["content"].(map[string]any)["text"]
		if last != tc.want {
			t.Fatalf("branch: got %v, want %s", last, tc.want)
		}
	}
}

func TestCancelEndsATurnUnlessIgnored(t *testing.T) {
	p := start(t, Options{})
	sid := p.handshake("/w", nil)

	id := p.request("session/prompt", promptParams(sid, Script{Steps: []Step{{Say: "start"}, {Hang: true}, {Say: "never"}}}.Encode()))
	p.next() // the first chunk
	p.write(map[string]any{"method": "session/cancel", "params": map[string]any{"sessionId": sid}})
	if got := stopReason(t, p.await(id, nil)); got != "cancelled" {
		t.Fatalf("stop reason %q", got)
	}

	id = p.request("session/prompt", promptParams(sid, Script{Steps: []Step{{IgnoreCancel: true, Say: "a"}, {SleepMs: 200}, {Say: "b"}}}.Encode()))
	p.next() // the turn is deaf from its first step on
	p.write(map[string]any{"method": "session/cancel", "params": map[string]any{"sessionId": sid}})
	if got := stopReason(t, p.await(id, nil)); got != "end_turn" {
		t.Fatalf("an ignored cancel must not end the turn, got %q", got)
	}
}

func TestStrictness(t *testing.T) {
	t.Run("capabilities", func(t *testing.T) {
		p := start(t, Options{})
		res := p.call("initialize", map[string]any{"protocolVersion": 1,
			"clientCapabilities": map[string]any{"fs": map[string]any{"readTextFile": true}}})
		if res.Error == nil {
			t.Fatal("fs capabilities must be refused")
		}
	})
	t.Run("cwd", func(t *testing.T) {
		p := start(t, Options{ExpectCwd: "/workspace"})
		p.call("initialize", map[string]any{"protocolVersion": 1})
		if res := p.call("session/new", map[string]any{"cwd": "/tmp", "mcpServers": []any{}}); res.Error == nil {
			t.Fatal("a cwd other than the workspace must be refused")
		}
	})
	t.Run("local MCP", func(t *testing.T) {
		p := start(t, Options{ExpectLocalMCP: "sandbox"})
		p.call("initialize", map[string]any{"protocolVersion": 1})
		remote := []any{map[string]any{"type": "http", "name": "sandbox", "url": "http://hands.example:8000/mcp", "headers": []any{}}}
		if res := p.call("session/new", map[string]any{"cwd": "/w", "mcpServers": remote}); res.Error == nil {
			t.Fatal("Hands off localhost must be refused")
		}
		local := []any{map[string]any{"type": "http", "name": "sandbox", "url": "http://localhost:8000/mcp", "headers": []any{}}}
		if res := p.call("session/new", map[string]any{"cwd": "/w", "mcpServers": local}); res.Error != nil {
			t.Fatalf("Hands on localhost: %v", res.Error)
		}
	})
	t.Run("continuation", func(t *testing.T) {
		p := start(t, Options{})
		sid := p.handshake("/w", nil)
		stopReason(t, p.call("session/prompt", promptParams(sid, "first")))
		if res := p.call("session/prompt", promptParams(sid, "first", "second")); res.Error == nil {
			t.Fatal("a prompt that repeats history must be refused")
		}
		stopReason(t, p.call("session/prompt", promptParams(sid, "second")))
	})
	t.Run("protocol version", func(t *testing.T) {
		p := start(t, Options{})
		for _, v := range []int{-1, 65536} {
			res := p.call("initialize", map[string]any{"protocolVersion": v})
			if res.Error == nil || res.Error.Code != codeInvalidParams {
				t.Fatalf("protocolVersion %d: %+v", v, res.Error)
			}
		}
	})
	t.Run("MCP server fields", func(t *testing.T) {
		p := start(t, Options{})
		p.call("initialize", map[string]any{"protocolVersion": 1})
		for name, server := range map[string]map[string]any{
			"http without headers":  {"type": "http", "name": "a", "url": "http://localhost/mcp"},
			"http without url":      {"type": "http", "name": "a", "headers": []any{}},
			"stdio without env":     {"name": "a", "command": "/bin/tool", "args": []any{}},
			"stdio without args":    {"name": "a", "command": "/bin/tool", "env": []any{}},
			"stdio without command": {"name": "a", "args": []any{}, "env": []any{}},
			"no name":               {"type": "http", "url": "http://localhost/mcp", "headers": []any{}},
		} {
			res := p.call("session/new", map[string]any{"cwd": "/w", "mcpServers": []any{server}})
			if res.Error == nil || res.Error.Code != codeInvalidParams {
				t.Errorf("%s: %+v", name, res.Error)
			}
		}
		complete := []any{
			map[string]any{"type": "http", "name": "a", "url": "http://localhost/mcp", "headers": []any{}},
			map[string]any{"name": "b", "command": "/bin/tool", "args": []any{}, "env": []any{}},
		}
		if res := p.call("session/new", map[string]any{"cwd": "/w", "mcpServers": complete}); res.Error != nil {
			t.Fatalf("complete servers: %v", res.Error)
		}
	})
	t.Run("load without a session id", func(t *testing.T) {
		p := start(t, Options{})
		p.call("initialize", map[string]any{"protocolVersion": 1})
		res := p.call("session/load", map[string]any{"cwd": "/w", "mcpServers": []any{}})
		if res.Error == nil || res.Error.Code != codeInvalidParams {
			t.Fatalf("a missing sessionId is an invalid request, not an unknown session: %+v", res.Error)
		}
	})
	t.Run("order", func(t *testing.T) {
		p := start(t, Options{})
		if res := p.call("session/new", map[string]any{"cwd": "/w", "mcpServers": []any{}}); res.Error == nil {
			t.Fatal("session/new before initialize must be refused")
		}
	})
}

func TestLoadReplaysAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	p := start(t, Options{StateDir: dir})
	sid := p.handshake("/w", nil)
	stopReason(t, p.call("session/prompt", promptParams(sid, Script{Steps: []Step{{Say: "one"}}}.Prompt("q1"))))
	stopReason(t, p.call("session/prompt", promptParams(sid, "q2")))

	q := start(t, Options{StateDir: dir})
	q.call("initialize", map[string]any{"protocolVersion": 1})
	res := q.call("session/load", map[string]any{"sessionId": sid, "cwd": "/w", "mcpServers": []any{}})
	if res.Error != nil {
		t.Fatalf("load: %v", res.Error)
	}
	if got := strings.Join(q.kinds(), " "); got != "user_message_chunk agent_message_chunk user_message_chunk agent_message_chunk" {
		t.Fatalf("replay: %s", got)
	}
	if res := q.call("session/load", map[string]any{"sessionId": "fake-missing", "cwd": "/w", "mcpServers": []any{}}); res.Error == nil {
		t.Fatal("loading an unknown session must fail")
	}
}

func TestMisbehaviour(t *testing.T) {
	t.Run("crash", func(t *testing.T) {
		p := start(t, Options{})
		sid := p.handshake("/w", nil)
		p.request("session/prompt", promptParams(sid, Script{Steps: []Step{{Say: "half"}, {Crash: true}}}.Encode()))
		select {
		case code := <-p.exited:
			if code != 1 {
				t.Fatalf("exit code %d", code)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no crash")
		}
	})
	t.Run("burst", func(t *testing.T) {
		p := start(t, Options{})
		sid := p.handshake("/w", nil)
		stopReason(t, p.call("session/prompt", promptParams(sid, Script{Steps: []Step{{Burst: &Burst{Count: 500, Size: 2048}}}}.Encode())))
		if n := len(p.kinds()); n != 500 {
			t.Fatalf("got %d chunks", n)
		}
	})
	t.Run("error and stop reason", func(t *testing.T) {
		p := start(t, Options{})
		sid := p.handshake("/w", nil)
		res := p.call("session/prompt", promptParams(sid, Script{Steps: []Step{{Fail: &RPCError{Code: -32603, Message: "model unavailable"}}}}.Encode()))
		if res.Error == nil || res.Error.Message != "model unavailable" {
			t.Fatalf("error: %+v", res.Error)
		}
		res = p.call("session/prompt", promptParams(sid, Script{Steps: []Step{{Stop: "refusal"}}}.Encode()))
		if got := stopReason(t, res); got != "refusal" {
			t.Fatalf("stop reason %q", got)
		}
	})
}

func TestCallsRealMCPTool(t *testing.T) {
	server := mcp.NewServer(&mcp.Implementation{Name: "test", Version: "0"}, nil)
	type args struct {
		Text string `json:"text"`
	}
	mcp.AddTool(server, &mcp.Tool{Name: "shout", Description: "upper-case"}, func(_ context.Context, req *mcp.CallToolRequest, a args) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: strings.ToUpper(a.Text)}}}, nil, nil
	})
	var gotAuth string
	mcpHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		mcpHandler.ServeHTTP(w, r)
	}))
	defer ts.Close()

	p := start(t, Options{ExpectLocalMCP: "sandbox"})
	servers := []any{map[string]any{"type": "http", "name": "sandbox", "url": ts.URL,
		"headers": []any{map[string]any{"name": "Authorization", "value": "Bearer t0k"}}}}
	sid := p.handshake("/w", servers)
	script := Script{Steps: []Step{
		{CallTool: &MCPCall{ID: "c1", Server: "sandbox", Tool: "shout", Args: json.RawMessage(`{"text":"hi"}`)}},
		{CallTool: &MCPCall{ID: "c2", Server: "absent", Tool: "x"}},
	}}
	stopReason(t, p.call("session/prompt", promptParams(sid, script.Encode())))
	if gotAuth != "Bearer t0k" {
		t.Fatalf("headers from session/new were not sent: %q", gotAuth)
	}
	var final []map[string]any
	for _, u := range p.updates {
		if u["sessionUpdate"] == "tool_call_update" && u["status"] != "in_progress" {
			final = append(final, u)
		}
	}
	if len(final) != 2 || final[0]["status"] != "completed" || final[1]["status"] != "failed" {
		t.Fatalf("final updates: %v", final)
	}
	text := final[0]["content"].([]any)[0].(map[string]any)["content"].(map[string]any)["text"]
	if text != "HI" {
		t.Fatalf("tool output %v", text)
	}
}

// ACP: text and resource_link are baseline prompt content; the rest is gated
// by prompt capabilities, of which the harness advertises none.
func TestPromptContentBlocks(t *testing.T) {
	p := start(t, Options{})
	sid := p.handshake("/w", nil)
	link := map[string]any{"type": "resource_link", "name": "a.png", "uri": "https://example.com/a.png"}
	text := map[string]any{"type": "text", "text": "look"}
	if res := p.call("session/prompt", map[string]any{"sessionId": sid, "prompt": []any{link, text}}); res.Error != nil {
		t.Fatalf("a resource_link block must be accepted: %v", res.Error)
	}
	image := map[string]any{"type": "image", "mimeType": "image/png", "data": "AA=="}
	if res := p.call("session/prompt", map[string]any{"sessionId": sid, "prompt": []any{image}}); res.Error == nil {
		t.Fatal("an image block was not advertised and must be refused")
	}
	if res := p.call("session/prompt", map[string]any{"sessionId": sid, "prompt": []any{map[string]any{"type": "resource_link", "name": "x"}}}); res.Error == nil {
		t.Fatal("a resource_link without uri must be refused")
	}
}

// JSON-RPC 2.0 section 5: a parse error is answered with "id": null.
func TestParseErrorCarriesNullID(t *testing.T) {
	var out strings.Builder
	if err := Run(context.Background(), Options{In: strings.NewReader("{not json\n"), Out: &out}); err != nil {
		t.Fatal(err)
	}
	var msg map[string]json.RawMessage
	if err := json.Unmarshal([]byte(out.String()), &msg); err != nil {
		t.Fatalf("%v: %q", err, out.String())
	}
	if id, ok := msg["id"]; !ok || string(id) != "null" {
		t.Fatalf(`want "id": null, got %s`, out.String())
	}
	if !strings.Contains(string(msg["error"]), "-32700") {
		t.Fatalf("want a parse error, got %s", out.String())
	}
}

func TestRunReturnsWhenContextEndsDuringARead(t *testing.T) {
	in, w := io.Pipe()
	defer w.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, Options{In: in, Out: io.Discard}) }()
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run is still blocked on its input after the context ended")
	}
}

// A permission request whose turn ends before the answer must not stay pending.
func TestPermissionRequestIsForgottenWhenTheTurnEnds(t *testing.T) {
	var out strings.Builder
	h := &harness{opts: Options{Log: io.Discard}, out: bufio.NewWriter(&out), sessions: map[string]*session{}, pending: map[string]chan rpcMessage{}}
	s := &session{ID: "s", cancelled: make(chan struct{}), announced: map[string]bool{}}

	early := PermissionStep{ToolCallID: "t1", Title: "x", Meanwhile: []Step{{Stop: "refusal"}}}
	if stop, rpcErr := h.requestPermission(context.Background(), s, early); stop != "refusal" || rpcErr != nil {
		t.Fatalf("meanwhile stop: %q %v", stop, rpcErr)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if stop, _ := h.requestPermission(ctx, s, PermissionStep{ToolCallID: "t2", Title: "x"}); stop != "cancelled" {
		t.Fatalf("context end: %q", stop)
	}
	if n := len(h.pending); n != 0 {
		t.Fatalf("%d permission requests still pending", n)
	}
}
