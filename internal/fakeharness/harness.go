package fakeharness

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Version is reported in the initialize response.
const Version = "1.0.0"

// JSON-RPC and ACP error codes used by the harness.
const (
	codeInvalidRequest   = -32600
	codeMethodNotFound   = -32601
	codeInvalidParams    = -32602
	codeInternal         = -32603
	codeResourceNotFound = -32002
)

// Options configure a harness.
type Options struct {
	In  io.Reader
	Out io.Writer
	// Log receives diagnostics, one line each.
	Log io.Writer
	// ExpectCwd, when set, is the only cwd session/new and session/load accept.
	ExpectCwd string
	// ExpectLocalMCP, when set, names an MCP server that every session must be
	// given, over HTTP on localhost.
	ExpectLocalMCP string
	// StateDir, when set, persists sessions so session/load works across restarts.
	StateDir string
	// Memory, when set, persists sessions there instead: for harnesses
	// that are goroutines of one process.
	Memory *Memory
	// Exit ends the process for a Crash step. Defaults to os.Exit.
	Exit func(code int)
}

type rpcMessage struct {
	JSONRPC string           `json:"jsonrpc"`
	ID      *json.RawMessage `json:"id,omitempty"`
	Method  string           `json:"method,omitempty"`
	Params  json.RawMessage  `json:"params,omitempty"`
	Result  json.RawMessage  `json:"result,omitempty"`
	Error   *RPCError        `json:"error,omitempty"`
}

type mcpServer struct {
	Type    string `json:"type,omitempty"`
	Name    string `json:"name"`
	URL     string `json:"url,omitempty"`
	Headers []struct {
		Name  string `json:"name"`
		Value string `json:"value"`
	} `json:"headers,omitempty"`
	Command string   `json:"command,omitempty"`
	Args    []string `json:"args,omitempty"`
	Env     []struct {
		Name  string `json:"name"`
		Value string `json:"value"`
	} `json:"env,omitempty"`
}

// check reports what ACP requires of the server's transport and is missing.
// A required list may be empty but not left out, which decodes as nil.
func (m mcpServer) check() *RPCError {
	if m.Name == "" {
		return invalid("an MCP server has no name")
	}
	switch m.Type {
	case "http", "sse":
		if m.URL == "" || m.Headers == nil {
			return invalid("MCP server %q (%s) needs url and headers", m.Name, m.Type)
		}
	case "":
		if m.Command == "" || m.Args == nil || m.Env == nil {
			return invalid("MCP server %q (stdio) needs command, args and env", m.Name)
		}
	default:
		return invalid("MCP server %q has unknown type %q", m.Name, m.Type)
	}
	return nil
}

// Memory keeps sessions between harnesses of one process.
type Memory struct {
	mu       sync.Mutex
	sessions map[string][]byte
}

func (m *Memory) load(id string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	raw, ok := m.sessions[id]
	return raw, ok
}

func (m *Memory) save(id string, raw []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sessions == nil {
		m.sessions = map[string][]byte{}
	}
	m.sessions[id] = raw
}

// Forget drops a session, as losing the harness's storage would.
func (m *Memory) Forget(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.sessions, id)
}

// Sessions returns the ids of the sessions kept.
func (m *Memory) Sessions() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for id := range m.sessions {
		out = append(out, id)
	}
	return out
}

type turn struct {
	Prompt []string `json:"prompt"`
	Reply  string   `json:"reply"`
}

type session struct {
	ID      string      `json:"id"`
	Cwd     string      `json:"cwd"`
	Model   string      `json:"model,omitempty"`
	History []turn      `json:"history"`
	MCP     []mcpServer `json:"-"`

	mu           sync.Mutex
	active       bool
	cancelled    chan struct{}
	ignoreCancel bool
	blocks       int // of the prompt being answered
	announced    map[string]bool
	reply        strings.Builder
}

type harness struct {
	opts Options

	writeMu sync.Mutex
	out     *bufio.Writer

	mu          sync.Mutex
	initialized bool
	sessions    map[string]*session
	nextID      int64
	pending     map[string]chan rpcMessage
}

// Run serves ACP on opts.In and opts.Out until the input ends or ctx is done.
func Run(ctx context.Context, opts Options) error {
	if opts.Log == nil {
		opts.Log = io.Discard
	}
	if opts.Exit == nil {
		opts.Exit = os.Exit
	}
	h := &harness{
		opts:     opts,
		out:      bufio.NewWriter(opts.Out),
		sessions: map[string]*session{},
		pending:  map[string]chan rpcMessage{},
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var turns sync.WaitGroup
	defer turns.Wait()

	// A read cannot be interrupted, so it happens on its own goroutine: Run
	// returns when ctx is done, and the reader ends with its input.
	type read struct {
		line []byte
		err  error
	}
	reads := make(chan read)
	go func() {
		reader := bufio.NewReaderSize(opts.In, 64*1024)
		for {
			line, err := reader.ReadBytes('\n')
			select {
			case reads <- read{line, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	for {
		var line []byte
		var err error
		select {
		case r := <-reads:
			line, err = r.line, r.err
		case <-ctx.Done():
			return ctx.Err()
		}
		if len(strings.TrimSpace(string(line))) > 0 {
			var msg rpcMessage
			if jsonErr := json.Unmarshal(line, &msg); jsonErr != nil {
				h.logf("unparseable message: %v", jsonErr)
				h.fail(nil, &RPCError{Code: -32700, Message: "parse error"})
			} else {
				h.dispatch(ctx, &turns, msg)
			}
		}
		if err != nil {
			cancel()
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) {
				return nil
			}
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (h *harness) logf(format string, args ...any) {
	fmt.Fprintf(h.opts.Log, "fake-harness: "+format+"\n", args...)
}

func (h *harness) send(msg rpcMessage) {
	msg.JSONRPC = "2.0"
	raw, err := json.Marshal(msg)
	if err != nil {
		h.logf("marshal: %v", err)
		return
	}
	h.writeMu.Lock()
	defer h.writeMu.Unlock()
	_, _ = h.out.Write(raw)
	_ = h.out.WriteByte('\n')
	_ = h.out.Flush()
}

func (h *harness) reply(id *json.RawMessage, result any) {
	raw, err := json.Marshal(result)
	if err != nil {
		h.fail(id, &RPCError{Code: codeInternal, Message: err.Error()})
		return
	}
	h.send(rpcMessage{ID: id, Result: raw})
}

func (h *harness) fail(id *json.RawMessage, rpcErr *RPCError) {
	h.logf("error response: %s", rpcErr.Message)
	if id == nil {
		// JSON-RPC: an error for a request whose id could not be read carries
		// "id": null rather than no id.
		null := json.RawMessage("null")
		id = &null
	}
	h.send(rpcMessage{ID: id, Error: rpcErr})
}

func invalid(format string, args ...any) *RPCError {
	return &RPCError{Code: codeInvalidParams, Message: "fake harness: " + fmt.Sprintf(format, args...)}
}

func (h *harness) dispatch(ctx context.Context, turns *sync.WaitGroup, msg rpcMessage) {
	switch {
	case msg.Method == "" && msg.ID != nil:
		h.mu.Lock()
		ch := h.pending[string(*msg.ID)]
		delete(h.pending, string(*msg.ID))
		h.mu.Unlock()
		if ch != nil {
			ch <- msg
		}
	case msg.ID == nil:
		if msg.Method == "session/cancel" {
			h.cancel(msg.Params)
		}
	default:
		switch msg.Method {
		case "initialize":
			h.initialize(msg)
		case "session/new":
			h.newSession(msg)
		case "session/load":
			h.loadSession(msg)
		case "session/set_model":
			h.setModel(msg)
		case "session/set_config_option":
			h.setConfigOption(msg)
		case "session/prompt":
			turns.Add(1)
			go func() {
				defer turns.Done()
				h.prompt(ctx, msg)
			}()
		default:
			h.fail(msg.ID, &RPCError{Code: codeMethodNotFound, Message: "method not found: " + msg.Method})
		}
	}
}

func (h *harness) initialize(msg rpcMessage) {
	var params struct {
		ProtocolVersion    *int64 `json:"protocolVersion"`
		ClientCapabilities struct {
			FS struct {
				ReadTextFile  bool `json:"readTextFile"`
				WriteTextFile bool `json:"writeTextFile"`
			} `json:"fs"`
			Terminal bool `json:"terminal"`
		} `json:"clientCapabilities"`
	}
	if err := json.Unmarshal(msg.Params, &params); err != nil || params.ProtocolVersion == nil {
		h.fail(msg.ID, invalid("initialize needs protocolVersion"))
		return
	}
	if v := *params.ProtocolVersion; v < 0 || v > 65535 {
		h.fail(msg.ID, invalid("protocolVersion %d is not a uint16", v))
		return
	}
	caps := params.ClientCapabilities
	if caps.FS.ReadTextFile || caps.FS.WriteTextFile || caps.Terminal {
		h.fail(msg.ID, invalid("the client must not offer fs or terminal capabilities"))
		return
	}
	h.mu.Lock()
	h.initialized = true
	h.mu.Unlock()
	h.reply(msg.ID, map[string]any{
		"protocolVersion": 1,
		"agentCapabilities": map[string]any{
			"loadSession":        true,
			"promptCapabilities": map[string]any{"image": false, "audio": false, "embeddedContext": false},
			"mcpCapabilities":    map[string]any{"http": true, "sse": false},
		},
		"agentInfo":   map[string]any{"name": "tars-fake-harness", "title": "TARS fake harness", "version": Version},
		"authMethods": []any{},
	})
}

type sessionParams struct {
	SessionID  string       `json:"sessionId"`
	Cwd        string       `json:"cwd"`
	MCPServers *[]mcpServer `json:"mcpServers"`
}

func (h *harness) checkSessionParams(raw json.RawMessage) (sessionParams, *RPCError) {
	var params sessionParams
	h.mu.Lock()
	initialized := h.initialized
	h.mu.Unlock()
	if !initialized {
		return params, &RPCError{Code: codeInvalidRequest, Message: "fake harness: initialize must come first"}
	}
	if err := json.Unmarshal(raw, &params); err != nil {
		return params, invalid("malformed params: %v", err)
	}
	if !filepath.IsAbs(params.Cwd) {
		return params, invalid("cwd %q is not absolute", params.Cwd)
	}
	if h.opts.ExpectCwd != "" && filepath.Clean(params.Cwd) != filepath.Clean(h.opts.ExpectCwd) {
		return params, invalid("cwd is %q, expected the workspace %q", params.Cwd, h.opts.ExpectCwd)
	}
	if params.MCPServers == nil {
		return params, invalid("mcpServers is required")
	}
	for _, s := range *params.MCPServers {
		if rpcErr := s.check(); rpcErr != nil {
			return params, rpcErr
		}
	}
	if name := h.opts.ExpectLocalMCP; name != "" {
		found := false
		for _, s := range *params.MCPServers {
			if s.Name != name {
				continue
			}
			u, err := url.Parse(s.URL)
			if s.Type != "http" || err != nil || (u.Hostname() != "localhost" && u.Hostname() != "127.0.0.1") {
				return params, invalid("MCP server %q must be HTTP on localhost, got type %q url %q", name, s.Type, s.URL)
			}
			found = true
		}
		if !found {
			return params, invalid("MCP server %q was not provided", name)
		}
	}
	return params, nil
}

func (h *harness) newSession(msg rpcMessage) {
	params, rpcErr := h.checkSessionParams(msg.Params)
	if rpcErr != nil {
		h.fail(msg.ID, rpcErr)
		return
	}
	buf := make([]byte, 8)
	_, _ = rand.Read(buf)
	s := &session{ID: "fake-" + hex.EncodeToString(buf), Cwd: params.Cwd, MCP: *params.MCPServers}
	h.mu.Lock()
	h.sessions[s.ID] = s
	h.mu.Unlock()
	h.persist(s)
	h.reply(msg.ID, map[string]any{"sessionId": s.ID})
}

func (h *harness) loadSession(msg rpcMessage) {
	params, rpcErr := h.checkSessionParams(msg.Params)
	if rpcErr != nil {
		h.fail(msg.ID, rpcErr)
		return
	}
	if params.SessionID == "" {
		h.fail(msg.ID, invalid("sessionId is required"))
		return
	}
	h.mu.Lock()
	s := h.sessions[params.SessionID]
	h.mu.Unlock()
	if s == nil && validSessionID(params.SessionID) {
		if raw, ok := h.stored(params.SessionID); ok {
			loaded := &session{}
			if json.Unmarshal(raw, loaded) == nil && loaded.ID == params.SessionID {
				s = loaded
				h.mu.Lock()
				h.sessions[s.ID] = s
				h.mu.Unlock()
			}
		}
	}
	if s == nil {
		h.fail(msg.ID, &RPCError{Code: codeResourceNotFound, Message: "session not found: " + params.SessionID})
		return
	}
	s.mu.Lock()
	s.Cwd, s.MCP = params.Cwd, *params.MCPServers
	history := append([]turn(nil), s.History...)
	s.mu.Unlock()

	// ACP: on load the agent replays the whole conversation as updates.
	for _, t := range history {
		for _, block := range t.Prompt {
			h.update(s.ID, map[string]any{"sessionUpdate": "user_message_chunk", "content": textBlock(block)})
		}
		if t.Reply != "" {
			h.update(s.ID, map[string]any{"sessionUpdate": "agent_message_chunk", "content": textBlock(t.Reply)})
		}
	}
	h.reply(msg.ID, map[string]any{})
}

func (h *harness) setModel(msg rpcMessage) {
	var params struct {
		SessionID string `json:"sessionId"`
		ModelID   string `json:"modelId"`
	}
	if err := json.Unmarshal(msg.Params, &params); err != nil || params.SessionID == "" || params.ModelID == "" {
		h.fail(msg.ID, invalid("session/set_model needs sessionId and modelId"))
		return
	}
	h.mu.Lock()
	s := h.sessions[params.SessionID]
	h.mu.Unlock()
	if s == nil {
		h.fail(msg.ID, &RPCError{Code: codeResourceNotFound, Message: "session not found: " + params.SessionID})
		return
	}
	s.mu.Lock()
	s.Model = params.ModelID
	s.mu.Unlock()
	h.persist(s)
	h.reply(msg.ID, map[string]any{})
}

func (h *harness) setConfigOption(msg rpcMessage) {
	var params struct {
		SessionID string `json:"sessionId"`
		ConfigID  string `json:"configId"`
		Value     string `json:"value"`
	}
	if err := json.Unmarshal(msg.Params, &params); err != nil || params.SessionID == "" || params.ConfigID == "" {
		h.fail(msg.ID, invalid("session/set_config_option needs sessionId and configId"))
		return
	}
	h.mu.Lock()
	s := h.sessions[params.SessionID]
	h.mu.Unlock()
	if s == nil {
		h.fail(msg.ID, &RPCError{Code: codeResourceNotFound, Message: "session not found: " + params.SessionID})
		return
	}
	if params.ConfigID == "model" {
		s.mu.Lock()
		s.Model = params.Value
		s.mu.Unlock()
		h.persist(s)
	}
	h.reply(msg.ID, map[string]any{})
}

func validSessionID(id string) bool {
	return id != "" && !strings.ContainsAny(id, `/\.`)
}

func (h *harness) statePath(id string) string {
	return filepath.Join(h.opts.StateDir, id+".json")
}

// stored reads a persisted session.
func (h *harness) stored(id string) ([]byte, bool) {
	switch {
	case h.opts.Memory != nil:
		return h.opts.Memory.load(id)
	case h.opts.StateDir != "":
		raw, err := os.ReadFile(h.statePath(id))
		return raw, err == nil
	}
	return nil, false
}

func (h *harness) persist(s *session) {
	if h.opts.StateDir == "" && h.opts.Memory == nil {
		return
	}
	s.mu.Lock()
	raw, err := json.Marshal(s)
	s.mu.Unlock()
	if err == nil && h.opts.Memory != nil {
		h.opts.Memory.save(s.ID, raw)
		return
	}
	if err == nil {
		err = os.MkdirAll(h.opts.StateDir, 0o700)
	}
	if err == nil {
		err = os.WriteFile(h.statePath(s.ID), raw, 0o600)
	}
	if err != nil {
		h.logf("persist session: %v", err)
	}
}

func (h *harness) cancel(raw json.RawMessage) {
	var params struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(raw, &params)
	h.mu.Lock()
	s := h.sessions[params.SessionID]
	h.mu.Unlock()
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active && s.cancelled != nil {
		select {
		case <-s.cancelled:
		default:
			close(s.cancelled)
		}
	}
}

func textBlock(text string) map[string]any {
	return map[string]any{"type": "text", "text": text}
}

func (h *harness) update(sessionID string, update map[string]any) {
	raw, _ := json.Marshal(map[string]any{"sessionId": sessionID, "update": update})
	h.send(rpcMessage{Method: "session/update", Params: raw})
}

// ---------------------------------------------------------------------------
// Prompt turns
// ---------------------------------------------------------------------------

func (h *harness) prompt(ctx context.Context, msg rpcMessage) {
	var params struct {
		SessionID string `json:"sessionId"`
		Prompt    []struct {
			Type string `json:"type"`
			Text string `json:"text"`
			Name string `json:"name"`
			URI  string `json:"uri"`
		} `json:"prompt"`
	}
	if err := json.Unmarshal(msg.Params, &params); err != nil {
		h.fail(msg.ID, invalid("malformed prompt: %v", err))
		return
	}
	h.mu.Lock()
	s := h.sessions[params.SessionID]
	h.mu.Unlock()
	if s == nil {
		h.fail(msg.ID, &RPCError{Code: codeResourceNotFound, Message: "session not found: " + params.SessionID})
		return
	}
	if len(params.Prompt) == 0 {
		h.fail(msg.ID, invalid("the prompt is empty"))
		return
	}
	var blocks []string
	for _, b := range params.Prompt {
		// ACP: text and resource_link are baseline; the rest need a prompt
		// capability, and none is advertised.
		switch b.Type {
		case "text":
			blocks = append(blocks, b.Text)
		case "resource_link":
			if b.Name == "" || b.URI == "" {
				h.fail(msg.ID, invalid("a resource_link block needs name and uri"))
				return
			}
			blocks = append(blocks, b.URI)
		default:
			h.fail(msg.ID, invalid("prompt block type %q was not advertised", b.Type))
			return
		}
	}

	s.mu.Lock()
	if s.active {
		s.mu.Unlock()
		h.fail(msg.ID, &RPCError{Code: codeInvalidRequest, Message: "fake harness: a prompt turn is already active"})
		return
	}
	s.blocks = len(blocks)
	// A continuation carries only what is new. Earlier turns arriving again
	// ahead of the new message mean the whole history was forwarded.
	seen := map[string]bool{}
	for _, t := range s.History {
		for _, b := range t.Prompt {
			seen[b] = true
		}
	}
	for _, b := range blocks[:len(blocks)-1] {
		if seen[b] {
			s.mu.Unlock()
			h.fail(msg.ID, invalid("the prompt repeats an earlier turn; only new content may be sent"))
			return
		}
	}
	s.active = true
	s.cancelled = make(chan struct{})
	s.ignoreCancel = false
	s.announced = map[string]bool{}
	s.reply.Reset()
	s.mu.Unlock()

	text := strings.Join(blocks, "\n")
	// The newest block with a script decides: what comes before it may be
	// a conversation handed over, with the scripts of turns long done.
	var script Script
	var found bool
	var err error
	for i := len(blocks) - 1; i >= 0 && !found && err == nil; i-- {
		script, found, err = Extract(blocks[i])
	}
	if err != nil {
		h.endTurn(s, blocks)
		h.fail(msg.ID, invalid("%v", err))
		return
	}
	if !found {
		script = Echo(text)
	}

	stop, rpcErr := h.runSteps(ctx, s, script.Steps)
	h.endTurn(s, blocks)
	if rpcErr != nil {
		h.fail(msg.ID, rpcErr)
		return
	}
	if stop == "" {
		stop = "end_turn"
	}
	h.reply(msg.ID, map[string]any{"stopReason": stop})
}

func (h *harness) endTurn(s *session, blocks []string) {
	s.mu.Lock()
	s.History = append(s.History, turn{Prompt: blocks, Reply: s.reply.String()})
	s.active = false
	s.mu.Unlock()
	h.persist(s)
}

func (s *session) isCancelled() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ignoreCancel {
		return false
	}
	select {
	case <-s.cancelled:
		return true
	default:
		return false
	}
}

// cancelSignal returns a channel closed on cancel, or nil when the turn is deaf.
func (s *session) cancelSignal() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ignoreCancel {
		return nil
	}
	return s.cancelled
}

// runSteps runs steps in order. A non-empty stop reason or an error ends the turn.
func (h *harness) runSteps(ctx context.Context, s *session, steps []Step) (string, *RPCError) {
	for _, step := range steps {
		if ctx.Err() != nil || s.isCancelled() {
			return "cancelled", nil
		}
		stop, rpcErr := h.runStep(ctx, s, step)
		if stop != "" || rpcErr != nil {
			return stop, rpcErr
		}
	}
	return "", nil
}

func (h *harness) runStep(ctx context.Context, s *session, step Step) (string, *RPCError) {
	if step.IgnoreCancel {
		s.mu.Lock()
		s.ignoreCancel = true
		s.mu.Unlock()
	}
	if step.Think != "" {
		h.chunks(s, "agent_thought_chunk", step.Think, step.Chunks, step.MessageID)
	}
	if step.Recall {
		s.mu.Lock()
		var replies []string
		for _, t := range s.History {
			replies = append(replies, t.Reply)
		}
		step.Say = fmt.Sprintf("recall turns=%d blocks=%d replies=%s", len(s.History), s.blocks, strings.Join(replies, "|"))
		s.mu.Unlock()
	}
	if step.Say != "" {
		h.chunks(s, "agent_message_chunk", step.Say, step.Chunks, step.MessageID)
		s.mu.Lock()
		s.reply.WriteString(step.Say)
		s.mu.Unlock()
	}
	if len(step.Plan) > 0 {
		h.update(s.ID, map[string]any{"sessionUpdate": "plan", "entries": step.Plan})
	}
	if step.Tool != nil {
		h.reportTool(s, *step.Tool)
	}
	if step.CallTool != nil {
		h.callAndReport(ctx, s, *step.CallTool)
	}
	if len(step.Result) > 0 {
		h.callAndReport(ctx, s, MCPCall{Server: ResultServer, Tool: "submit_result", Args: step.Result})
	}
	if step.Usage != nil {
		u := step.Usage
		usage := map[string]any{
			"totalTokens": u.InputTokens + u.OutputTokens, "inputTokens": u.InputTokens, "outputTokens": u.OutputTokens,
		}
		cumulative := map[string]any{}
		for k, v := range usage {
			cumulative[k] = v
		}
		if u.Model != "" {
			cumulative["models"] = []any{map[string]any{"model": u.Model, "usage": usage}}
		}
		h.update(s.ID, map[string]any{
			"sessionUpdate": "usage_update", "used": u.InputTokens + u.OutputTokens, "size": 1000000, "cumulativeUsage": cumulative,
		})
	}
	if step.Burst != nil {
		payload := strings.Repeat("x", max(step.Burst.Size, 1))
		for i := 0; i < step.Burst.Count; i++ {
			h.update(s.ID, map[string]any{"sessionUpdate": "agent_message_chunk", "content": textBlock(payload)})
		}
	}
	if step.Permission != nil {
		if stop, rpcErr := h.requestPermission(ctx, s, *step.Permission); stop != "" || rpcErr != nil {
			return stop, rpcErr
		}
	}
	if step.SleepMs > 0 {
		select {
		case <-time.After(time.Duration(step.SleepMs) * time.Millisecond):
		case <-s.cancelSignal():
			return "cancelled", nil
		case <-ctx.Done():
			return "cancelled", nil
		}
	}
	if step.Hang {
		select {
		case <-s.cancelSignal():
			return "cancelled", nil
		case <-ctx.Done():
			return "cancelled", nil
		}
	}
	if step.Crash {
		h.logf("crashing on request")
		h.opts.Exit(1)
		return "cancelled", nil
	}
	if step.Fail != nil {
		return "", step.Fail
	}
	return step.Stop, nil
}

func (h *harness) chunks(s *session, kind, text string, n int, messageID string) {
	if n < 1 {
		n = 1
	}
	runes := []rune(text)
	if n > len(runes) {
		n = max(len(runes), 1)
	}
	size := (len(runes) + n - 1) / n
	for start := 0; start < len(runes); start += size {
		end := min(start+size, len(runes))
		update := map[string]any{"sessionUpdate": kind, "content": textBlock(string(runes[start:end]))}
		if messageID != "" {
			update["messageId"] = messageID
		}
		h.update(s.ID, update)
	}
}

func rawOrNil(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	return raw
}

// announce reports a tool call, unless that was done; it says whether it did.
func (h *harness) announce(s *session, id, title, name, kind string, input json.RawMessage) bool {
	s.mu.Lock()
	done := s.announced[id]
	s.announced[id] = true
	s.mu.Unlock()
	if done {
		return false
	}
	if kind == "" {
		kind = "other"
	}
	update := map[string]any{"sessionUpdate": "tool_call", "toolCallId": id, "title": title, "kind": kind, "status": "pending"}
	if name != "" {
		update["name"] = name
	}
	if v := rawOrNil(input); v != nil {
		update["rawInput"] = v
	}
	h.update(s.ID, update)
	return true
}

func (h *harness) finishTool(s *session, id, status, output string) {
	update := map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": id, "status": status}
	if output != "" {
		update["content"] = []any{map[string]any{"type": "content", "content": textBlock(output)}}
	}
	h.update(s.ID, update)
}

func (h *harness) reportTool(s *session, t ToolStep) {
	running := map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": t.ID, "status": "in_progress"}
	if !h.announce(s, t.ID, t.Title, t.Name, t.Kind, t.Input) {
		// A call announced earlier gets its input now, as a harness does
		// that announces a call before it knows what it is called with.
		if v := rawOrNil(t.Input); v != nil {
			running["rawInput"] = v
		}
	}
	h.update(s.ID, running)
	if t.Open {
		return
	}
	status := t.Status
	if status == "" {
		status = "completed"
	}
	h.finishTool(s, t.ID, status, t.Output)
}

func (h *harness) callAndReport(ctx context.Context, s *session, call MCPCall) {
	id := call.ID
	if id == "" {
		buf := make([]byte, 6)
		_, _ = rand.Read(buf)
		id = "call-" + hex.EncodeToString(buf)
	}
	name := "mcp__" + call.Server + "__" + call.Tool
	h.announce(s, id, call.Server+": "+call.Tool, name, "other", call.Args)
	h.update(s.ID, map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": id, "status": "in_progress"})
	output, failed, err := h.callMCP(ctx, s, call)
	if err != nil {
		h.logf("MCP call %s failed: %v", name, err)
		h.finishTool(s, id, "failed", err.Error())
		return
	}
	status := "completed"
	if failed {
		status = "failed"
	}
	h.finishTool(s, id, status, output)
}

func (h *harness) requestPermission(ctx context.Context, s *session, p PermissionStep) (string, *RPCError) {
	options := p.Options
	if len(options) == 0 {
		options = DefaultPermissionOptions
	}
	h.announce(s, p.ToolCallID, p.Title, "", p.Kind, p.Input)

	h.mu.Lock()
	h.nextID++
	idRaw := json.RawMessage(fmt.Sprintf("%d", h.nextID))
	answer := make(chan rpcMessage, 1)
	h.pending[string(idRaw)] = answer
	h.mu.Unlock()
	// The turn can end before the answer comes; the entry must not outlive it.
	defer func() {
		h.mu.Lock()
		delete(h.pending, string(idRaw))
		h.mu.Unlock()
	}()

	toolCall := map[string]any{"toolCallId": p.ToolCallID, "title": p.Title, "status": "pending"}
	if p.Kind != "" {
		toolCall["kind"] = p.Kind
	}
	if v := rawOrNil(p.Input); v != nil {
		toolCall["rawInput"] = v
	}
	params, _ := json.Marshal(map[string]any{"sessionId": s.ID, "toolCall": toolCall, "options": options})
	h.send(rpcMessage{ID: &idRaw, Method: "session/request_permission", Params: params})

	if stop, rpcErr := h.runSteps(ctx, s, p.Meanwhile); rpcErr != nil || (stop != "" && stop != "cancelled") {
		return stop, rpcErr
	}

	var response rpcMessage
	select {
	case response = <-answer:
	case <-ctx.Done():
		return "cancelled", nil
	}
	if response.Error != nil {
		return "", &RPCError{Code: codeInternal, Message: "fake harness: permission request failed: " + response.Error.Message}
	}
	var result struct {
		Outcome struct {
			Outcome  string `json:"outcome"`
			OptionID string `json:"optionId"`
		} `json:"outcome"`
	}
	if err := json.Unmarshal(response.Result, &result); err != nil {
		return "", invalid("malformed permission response: %v", err)
	}
	switch result.Outcome.Outcome {
	case "cancelled":
		return "cancelled", nil
	case "selected":
		for _, o := range options {
			if o.OptionID == result.Outcome.OptionID {
				if strings.HasPrefix(o.Kind, "allow") {
					return h.runSteps(ctx, s, p.OnAllow)
				}
				return h.runSteps(ctx, s, p.OnReject)
			}
		}
		return "", invalid("permission answer selects unknown option %q", result.Outcome.OptionID)
	default:
		return "", invalid("unknown permission outcome %q", result.Outcome.Outcome)
	}
}
