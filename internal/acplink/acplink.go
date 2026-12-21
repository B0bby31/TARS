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

// Resumable is a transport whose peer keeps what it sent until told that
// it is stored, and can be reached again after the connection is gone: a
// relay. The link's checkpoints are counted in its sequence numbers.
type Resumable interface {
	// Seq is the sequence number of the message Recv returned last. It is
	// called from the goroutine that calls Recv.
	Seq() int64
	// Ack tells the peer that everything up to seq is stored.
	Ack(seq int64)
	// Detach closes the transport asking the peer to connect again.
	Detach()
	// Dropped says whether a Recv error leaves the peer able to come back.
	Dropped(err error) bool
}

// Link is an engine.Link backed by an ACP session.
type Link struct {
	conn    *acp.Conn
	rt      Resumable // nil when the transport is not one
	resumed bool
	session string
	caps    acp.AgentCapabilities
	// Agent is what the harness said it is.
	Agent *acp.Implementation

	signals chan engine.Signal
	closed  chan struct{}
	once    sync.Once

	mu sync.Mutex
	// turn is the run whose prompt turn is in flight; empty between turns.
	turn string
	// asked holds the options of the permission requests of this turn, by
	// JSON-RPC request id, and answered what each was told.
	asked    map[string][]acp.PermissionOption
	answered map[string]acp.PermissionOutcome
	// first is the checkpoint the link started from.
	first engine.Checkpoint
	// handshakeSeq is the sequence number of the answer to session/new.
	handshakeSeq int64
	// tr belongs to the connection's reading goroutine.
	tr bridge.Translator
}

var _ engine.Link = (*Link)(nil)

// The JSON-RPC ids of the requests a link makes. They are fixed, so that a
// request repeated by another replica is the same request to a relay.
const (
	idInitialize = "tars-initialize"
	idSessionNew = "tars-session-new"
	idPrompt     = "tars-prompt:"
)

// state is a link between two messages, as one replica hands it to another.
type state struct {
	Session    string                            `json:"session"`
	Caps       acp.AgentCapabilities             `json:"caps"`
	Agent      *acp.Implementation               `json:"agent,omitempty"`
	Turn       string                            `json:"turn,omitempty"`
	Asked      map[string][]acp.PermissionOption `json:"asked,omitempty"`
	Answered   map[string]acp.PermissionOutcome  `json:"answered,omitempty"`
	Translator json.RawMessage                   `json:"translator,omitempty"`
}

func newLink(t acp.Transport) *Link {
	l := &Link{signals: make(chan engine.Signal), closed: make(chan struct{})}
	l.conn = acp.NewConn(t, l)
	l.rt, _ = t.(Resumable)
	if rs, ok := t.(ResultSource); ok {
		rs.OnResult(func(raw json.RawMessage) { l.send(engine.Signal{Result: raw}) })
	}
	return l
}

func (l *Link) run() {
	err := l.conn.Run()
	sig := engine.Signal{Err: err}
	if l.rt != nil {
		sig.Dropped = l.rt.Dropped(err)
	}
	select {
	case l.signals <- sig:
	case <-l.closed:
	}
}

// Open initializes the harness on the transport and creates its session.
// The transport is closed if that fails.
func Open(ctx context.Context, t acp.Transport, setup Setup) (*Link, error) {
	l := newLink(t)
	go l.run()
	if err := l.handshake(ctx, setup); err != nil {
		l.Close()
		return nil, err
	}
	l.mu.Lock()
	l.first = engine.Checkpoint{State: l.snapshot()}
	if l.rt != nil {
		// The answer to session/new is the last message taken so far: the
		// harness says nothing more until it is prompted.
		l.first.Seq = l.handshakeSeq
	}
	l.mu.Unlock()
	return l, nil
}

// Resume continues the link another replica held, from its checkpoint. The
// harness is not set up again; whatever it sent after the checkpoint is
// expected to arrive once more.
func Resume(t acp.Transport, at engine.Checkpoint) (*Link, error) {
	var st state
	if err := json.Unmarshal(at.State, &st); err != nil || st.Session == "" {
		return nil, fmt.Errorf("the session has no link to resume (%v)", err)
	}
	l := newLink(t)
	l.resumed = true
	l.session, l.caps, l.Agent = st.Session, st.Caps, st.Agent
	l.turn, l.asked, l.answered = st.Turn, st.Asked, st.Answered
	if err := l.tr.Restore(st.Translator); err != nil {
		return nil, err
	}
	l.first = engine.Checkpoint{Seq: at.Seq, State: at.State, Resumed: true}
	if l.turn != "" {
		l.conn.Expect(idPrompt+l.turn, l.turnEnded)
	}
	go l.run()
	return l, nil
}

// snapshot encodes the link's state. The caller holds l.mu and is, or has
// stopped, the reading goroutine.
func (l *Link) snapshot() json.RawMessage {
	raw, _ := json.Marshal(state{
		Session: l.session, Caps: l.caps, Agent: l.Agent, Turn: l.turn,
		Asked: l.asked, Answered: l.answered, Translator: l.tr.State(),
	})
	return raw
}

// Checkpoint implements engine.Link.
func (l *Link) Checkpoint() engine.Checkpoint { return l.first }

// Ack implements engine.Link.
func (l *Link) Ack(seq int64) {
	if l.rt != nil && seq > 0 {
		l.rt.Ack(seq)
	}
}

// Abort cuts the link the way a dying process would: without a word.
func (l *Link) Abort() {
	l.once.Do(func() {
		close(l.closed)
		if a, ok := l.rt.(interface{ Abort() }); ok {
			a.Abort()
			return
		}
		_ = l.conn.Close()
	})
}

// Detach implements engine.Link.
func (l *Link) Detach() {
	l.once.Do(func() {
		close(l.closed)
		if l.rt != nil {
			l.rt.Detach()
			return
		}
		_ = l.conn.Close()
	})
}

func (l *Link) handshake(ctx context.Context, setup Setup) error {
	// No fs and no terminal: the harness reads the workspace itself, and
	// edits and commands go through Hands.
	var init acp.InitializeResponse
	err := l.conn.CallAs(ctx, idInitialize, acp.MethodInitialize, acp.InitializeRequest{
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
	done := make(chan error, 1)
	err = l.conn.GoAs(idSessionNew, acp.MethodSessionNew, acp.SessionRequest{Cwd: setup.Cwd, MCPServers: servers, Meta: setup.Meta},
		func(raw json.RawMessage, err error) {
			if err == nil && len(raw) > 0 && string(raw) != "null" {
				err = json.Unmarshal(raw, &created)
			}
			if l.rt != nil {
				l.handshakeSeq = l.rt.Seq() // this is the reading goroutine
			}
			done <- err
		})
	if err == nil {
		select {
		case err = <-done:
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	if err != nil {
		return fmt.Errorf("session/new: %w", err)
	}
	if created.SessionID == "" {
		return errors.New("session/new returned no session id")
	}
	l.session = created.SessionID
	return nil
}

// send delivers a signal, with the checkpoint it leaves the link at,
// unless the link has been closed. It is called from the reading goroutine.
func (l *Link) send(sig engine.Signal) {
	if l.rt != nil {
		l.mu.Lock()
		sig.Seq, sig.State = l.rt.Seq(), l.snapshot()
		l.mu.Unlock()
	}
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

// StartTurn implements engine.Link. Starting the turn of a run twice sends
// its prompt under the same id, which a relay forwards once.
func (l *Link) StartTurn(_ context.Context, turn engine.Turn) error {
	prompt, err := bridge.Prompt(turn.Messages, l.caps)
	if err != nil {
		return err
	}
	l.mu.Lock()
	if l.turn != "" && l.turn != turn.RunID {
		l.mu.Unlock()
		return errors.New("a prompt turn is already in flight")
	}
	fresh := l.turn == ""
	l.turn = turn.RunID
	l.mu.Unlock()
	err = l.conn.GoAs(idPrompt+turn.RunID, acp.MethodSessionPrompt, acp.PromptRequest{SessionID: l.session, Prompt: prompt}, l.turnEnded)
	if err != nil && fresh {
		l.mu.Lock()
		l.turn = ""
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
	l.turn = ""
	l.asked, l.answered = nil, nil // a question dies with its turn
	l.mu.Unlock()
	l.send(sig)
}

// Cancel implements engine.Link.
func (l *Link) Cancel(context.Context) error {
	l.mu.Lock()
	busy := l.turn != ""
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
	busy := l.turn != ""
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
		busy := l.turn != ""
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

// Answer implements engine.Link. A question answered before is told the
// same thing again, whatever answer says: a relay forwards one answer, and
// a harness must never get two different ones.
func (l *Link) Answer(_ context.Context, requestID string, answer engine.Answer) error {
	l.mu.Lock()
	options, ok := l.asked[requestID]
	outcome, again := l.answered[requestID]
	if ok && !again {
		outcome = outcomeOf(options, answer)
		if l.answered == nil {
			l.answered = map[string]acp.PermissionOutcome{}
		}
		l.answered[requestID] = outcome
	}
	l.mu.Unlock()
	if !ok {
		return fmt.Errorf("the agent is not waiting for an answer to %s", requestID)
	}
	return l.conn.Respond(json.RawMessage(requestID), acp.PermissionResponse{Outcome: outcome})
}

func outcomeOf(options []acp.PermissionOption, answer engine.Answer) acp.PermissionOutcome {
	switch {
	case answer.Refused:
		return refuse(options)
	case answer.Cancelled:
		return acp.PermissionOutcome{Outcome: "cancelled"}
	}
	var payload struct {
		OptionID string `json:"optionId"`
	}
	_ = json.Unmarshal(answer.Payload, &payload)
	for _, o := range options {
		if o.OptionID == payload.OptionID {
			return acp.PermissionOutcome{Outcome: "selected", OptionID: payload.OptionID}
		}
	}
	// The engine validated the payload; this cannot be a client's mistake
	// any more. The harness must still get an answer.
	return refuse(options)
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
