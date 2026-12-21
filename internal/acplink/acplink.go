// Package acplink drives one harness over ACP and presents it to the engine
// as an AG-UI-speaking agent link.
package acplink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/bridge"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// Setup is what a harness is told when its session is created. None of it
// comes from an API client.
type Setup struct {
	// Cwd is the workspace, an absolute path where the harness runs.
	Cwd string
	// MCPServers are the profile's MCP servers.
	MCPServers []acp.MCPServer
	// ClientVersion is reported to the harness.
	ClientVersion string
	// Meta is the profile's _meta for session/new: options of the harness
	// that ACP has no field for, such as tool restrictions. Opaque here.
	Meta json.RawMessage
}

// ResultSource is a transport that also carries structured results, outside
// ACP. The handler is called in order with the transport's messages.
type ResultSource interface {
	OnResult(func(json.RawMessage))
}

// Link is an engine.Link backed by an ACP session.
type Link struct {
	conn    *acp.Conn
	session string
	caps    acp.AgentCapabilities
	// Agent is what the harness said it is.
	Agent *acp.Implementation

	signals chan engine.Signal
	closed  chan struct{}
	once    sync.Once

	mu   sync.Mutex
	busy bool // a prompt turn is in flight
	// asked holds the options of the permission requests not yet answered,
	// by JSON-RPC request id.
	asked map[string][]acp.PermissionOption
	// tr belongs to the connection's reading goroutine.
	tr bridge.Translator
}

var _ engine.Link = (*Link)(nil)

// Open initializes the harness on the transport and creates its session.
// The transport is closed if that fails.
func Open(ctx context.Context, t acp.Transport, setup Setup) (*Link, error) {
	l := &Link{signals: make(chan engine.Signal), closed: make(chan struct{})}
	l.conn = acp.NewConn(t, l)
	if rs, ok := t.(ResultSource); ok {
		rs.OnResult(func(raw json.RawMessage) { l.send(engine.Signal{Result: raw}) })
	}
	go func() {
		err := l.conn.Run()
		l.send(engine.Signal{Err: err})
	}()
	if err := l.handshake(ctx, setup); err != nil {
		l.Close()
		return nil, err
	}
	return l, nil
}

func (l *Link) handshake(ctx context.Context, setup Setup) error {
	// No fs and no terminal: the harness reads the workspace itself, and
	// edits and commands go through Hands.
	var init acp.InitializeResponse
	err := l.conn.Call(ctx, acp.MethodInitialize, acp.InitializeRequest{
		ProtocolVersion: acp.ProtocolVersion,
		ClientInfo:      &acp.Implementation{Name: "tars-orchestrator", Title: "TARS", Version: setup.ClientVersion},
	}, &init)
	if err != nil {
		return fmt.Errorf("initialize: %w", err)
	}
	if init.ProtocolVersion != acp.ProtocolVersion {
		return fmt.Errorf("the harness speaks ACP version %d, not %d", init.ProtocolVersion, acp.ProtocolVersion)
	}
	l.caps, l.Agent = init.AgentCapabilities, init.AgentInfo

	servers := setup.MCPServers
	if servers == nil {
		servers = []acp.MCPServer{}
	}
	var created acp.NewSessionResponse
	if err := l.conn.Call(ctx, acp.MethodSessionNew, acp.SessionRequest{Cwd: setup.Cwd, MCPServers: servers, Meta: setup.Meta}, &created); err != nil {
		return fmt.Errorf("session/new: %w", err)
	}
	if created.SessionID == "" {
		return errors.New("session/new returned no session id")
	}
	l.session = created.SessionID
	return nil
}

// send delivers a signal unless the link has been closed.
func (l *Link) send(sig engine.Signal) {
	select {
	case l.signals <- sig:
	case <-l.closed:
	}
}

// Signals implements engine.Link.
func (l *Link) Signals() <-chan engine.Signal { return l.signals }

// Close implements engine.Link.
func (l *Link) Close() {
	l.once.Do(func() {
		close(l.closed)
		_ = l.conn.Close()
	})
}

// StartTurn implements engine.Link.
func (l *Link) StartTurn(_ context.Context, turn engine.Turn) error {
	prompt, err := bridge.Prompt(turn.Messages, l.caps)
	if err != nil {
		return err
	}
	l.mu.Lock()
	if l.busy {
		l.mu.Unlock()
		return errors.New("a prompt turn is already in flight")
	}
	l.busy = true
	l.mu.Unlock()
	err = l.conn.Go(acp.MethodSessionPrompt, acp.PromptRequest{SessionID: l.session, Prompt: prompt}, l.turnEnded)
	if err != nil {
		l.mu.Lock()
		l.busy = false
		l.mu.Unlock()
	}
	return err
}

// turnEnded handles the answer to session/prompt.
func (l *Link) turnEnded(raw json.RawMessage, err error) {
	var rpc *acp.Error
	if err != nil && !errors.As(err, &rpc) {
		return // the connection ended; that is reported on its own
	}
	sig := engine.Signal{End: &engine.TurnEnd{}}
	var res acp.PromptResponse
	switch {
	case rpc != nil:
		sig.End.Err = &api.RunError{Message: rpc.Message}
	case json.Unmarshal(raw, &res) != nil || res.StopReason == "":
		sig.End.Err = &api.RunError{Message: "The agent ended its turn without a stop reason."}
	default:
		sig.End.Cancelled = res.StopReason == acp.StopCancelled
		if res.Usage != nil {
			sig.Usage = bridge.Usage(*res.Usage)
		}
	}
	// Whatever a failed or cancelled turn left open is closed with the run.
	sig.Events = l.tr.End(sig.End.Cancelled || sig.End.Err != nil)
	l.mu.Lock()
	l.busy = false
	l.asked = nil // a question dies with its turn
	l.mu.Unlock()
	l.send(sig)
}

// Cancel implements engine.Link.
func (l *Link) Cancel(context.Context) error {
	l.mu.Lock()
	busy := l.busy
	l.mu.Unlock()
	if !busy {
		return nil
	}
	return l.conn.Notify(acp.MethodSessionCancel, acp.CancelNotification{SessionID: l.session})
}

// Notification implements acp.Handler.
func (l *Link) Notification(method string, params json.RawMessage) {
	if method != acp.MethodSessionUpdate {
		return
	}
	var n acp.SessionNotification
	if json.Unmarshal(params, &n) != nil || n.SessionID != l.session {
		return
	}
	l.mu.Lock()
	busy := l.busy
	l.mu.Unlock()
	if !busy {
		return // nothing is running that the update could belong to
	}
	out := l.tr.Update(n.Update)
	if len(out.Events) > 0 || out.Usage != nil {
		l.send(engine.Signal{Events: out.Events, Usage: out.Usage})
	}
}

// Request implements acp.Handler.
func (l *Link) Request(id json.RawMessage, method string, params json.RawMessage) {
	switch method {
	case acp.MethodRequestPermission:
		var req acp.PermissionRequest
		_ = json.Unmarshal(params, &req)
		l.mu.Lock()
		busy := l.busy
		if busy {
			if l.asked == nil {
				l.asked = map[string][]acp.PermissionOption{}
			}
			l.asked[string(id)] = req.Options
		}
		l.mu.Unlock()
		if !busy || req.SessionID != l.session {
			// No turn the question could belong to.
			_ = l.conn.Respond(id, acp.PermissionResponse{Outcome: refuse(req.Options)})
			return
		}
		// The request describes its tool call, which may be the first the
		// client hears of it. The run stops here, so what is open is closed.
		var events []agui.Event
		if req.ToolCall.ToolCallID != "" {
			call := req.ToolCall
			call.SessionUpdate = acp.UpdateToolCallMore
			events = l.tr.Update(call).Events
		}
		events = append(events, l.tr.Suspend()...)
		l.send(engine.Signal{Events: events, Ask: &engine.Ask{RequestID: string(id), Interrupt: interruptOf(req)}})
	default:
		// fs/* and terminal/* were not offered.
		_ = l.conn.RespondError(id, acp.CodeMethodNotFound, "method not found: "+method)
	}
}

// ReasonToolApproval is the reason of an interrupt that stands for a
// permission request.
const ReasonToolApproval = "tool_approval"

// interruptOf describes a permission request as an AG-UI interrupt: the
// answer selects one of the harness's options by its optionId.
func interruptOf(req acp.PermissionRequest) agui.Interrupt {
	choices, options := []any{}, []any{}
	for _, o := range req.Options {
		choices = append(choices, map[string]any{"const": o.OptionID, "title": o.Name})
		options = append(options, map[string]any{"optionId": o.OptionID, "name": o.Name, "kind": o.Kind})
	}
	message := req.ToolCall.Title
	if message == "" {
		message = "The agent asks for permission to go on."
	}
	optionID := map[string]any{"type": "string"}
	if len(choices) > 0 {
		optionID["oneOf"] = choices
	}
	return agui.Interrupt{
		Reason: ReasonToolApproval, Message: message, ToolCallID: req.ToolCall.ToolCallID,
		ResponseSchema: map[string]any{
			"type": "object", "required": []any{"optionId"}, "additionalProperties": false,
			"properties": map[string]any{"optionId": optionID},
		},
		Metadata: map[string]any{"options": options},
	}
}

// Answer implements engine.Link.
func (l *Link) Answer(_ context.Context, requestID string, answer engine.Answer) error {
	l.mu.Lock()
	options, ok := l.asked[requestID]
	delete(l.asked, requestID)
	l.mu.Unlock()
	if !ok {
		return fmt.Errorf("the agent is not waiting for an answer to %s", requestID)
	}
	outcome := acp.PermissionOutcome{Outcome: "cancelled"}
	switch {
	case answer.Refused:
		outcome = refuse(options)
	case !answer.Cancelled:
		var payload struct {
			OptionID string `json:"optionId"`
		}
		_ = json.Unmarshal(answer.Payload, &payload)
		found := false
		for _, o := range options {
			found = found || o.OptionID == payload.OptionID
		}
		if !found {
			// The engine validated the payload; this cannot be a client's
			// mistake any more. The harness must still get an answer.
			outcome = refuse(options)
			break
		}
		outcome = acp.PermissionOutcome{Outcome: "selected", OptionID: payload.OptionID}
	}
	return l.conn.Respond(json.RawMessage(requestID), acp.PermissionResponse{Outcome: outcome})
}

// refuse answers a permission request when nobody can be asked: with the
// harness's own option to reject, or failing that as cancelled.
func refuse(options []acp.PermissionOption) acp.PermissionOutcome {
	for _, kind := range []string{"reject_once", "reject_always"} {
		for _, o := range options {
			if o.Kind == kind {
				return acp.PermissionOutcome{Outcome: "selected", OptionID: o.OptionID}
			}
		}
	}
	for _, o := range options {
		if strings.HasPrefix(o.Kind, "reject") {
			return acp.PermissionOutcome{Outcome: "selected", OptionID: o.OptionID}
		}
	}
	return acp.PermissionOutcome{Outcome: "cancelled"}
}
