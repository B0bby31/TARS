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
	"unicode/utf8"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/bridge"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/ids"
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
	// Model, when non-empty, is applied after session/new or session/load via
	// session/set_model (falling back to session/set_config_option).
	Model string
	// Rehydrate is the state of the link the session had before it
	// hibernated. With it the harness is asked to load the session it had
	// then, instead of starting a new one.
	Rehydrate json.RawMessage
	// Seed is the conversation so far as text, given to a harness that
	// could not load its own record of it, ahead of its first prompt.
	Seed string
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
	// reading starts the reading goroutine, once.
	reading sync.Once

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
	// seed is prepended to the next prompt; Loaded says whether the
	// harness loaded the session it had before.
	seed   string
	Loaded bool
	// meter turns the session totals the harness reports into the usage of
	// the turn in flight.
	meter bridge.Meter
	// tr belongs to the connection's reading goroutine.
	tr bridge.Translator
}

var _ engine.Link = (*Link)(nil)

// The JSON-RPC ids of the requests a link makes. Those of initialize and of
// a run's prompt are fixed, so that a request repeated by another replica is
// the same request to a relay, which forwards it once and has kept the
// answer. A request for a session is new each time it is made: it carries
// the credentials of the replica that makes it, and the session a harness
// made for a replica that stored nothing is not one to go on with.
const (
	idInitialize      = "tars-initialize"
	idSessionNew      = "tars-session-new:"
	idSessionLoad     = "tars-session-load:"
	idSetModel        = "tars-set-model:"
	idSetConfigOption = "tars-set-config-option:"
	idPrompt          = "tars-prompt:"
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
	// Seed is the conversation still to be handed to a harness that
	// started without it.
	Seed string `json:"seed,omitempty"`
	// Meter is where the count of the turn's usage stands.
	Meter bridge.Meter `json:"meter,omitzero"`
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

// read starts reading the connection, unless that has been done.
func (l *Link) read() { l.reading.Do(func() { go l.run() }) }

// reply is the answer to a request of the handshake, and where in a relay's
// numbering it is.
type reply struct {
	raw json.RawMessage
	err error
	seq int64
}

// expect registers for the answer to the request with the given id.
func (l *Link) expect(id string) <-chan reply {
	ch := make(chan reply, 1)
	l.conn.Expect(id, func(raw json.RawMessage, err error) {
		r := reply{raw: raw, err: err}
		if l.rt != nil {
			r.seq = l.rt.Seq() // this is the reading goroutine
		}
		ch <- r
	})
	return ch
}

// Open initializes the harness on the transport and creates its session.
// The transport is closed if that fails.
func Open(ctx context.Context, t acp.Transport, setup Setup) (*Link, error) {
	l := newLink(t)
	// A relay whose harness an earlier replica set up sends the answers it
	// has kept as soon as it is read from: whoever waits for the one to
	// initialize must be known before that.
	initialized := l.expect(idInitialize)
	l.read()
	if err := l.handshake(ctx, setup, initialized); err != nil {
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
	l.turn, l.asked, l.answered, l.seed, l.meter = st.Turn, st.Asked, st.Answered, st.Seed, st.Meter
	if err := l.tr.Restore(st.Translator); err != nil {
		return nil, err
	}
	l.first = engine.Checkpoint{Seq: at.Seq, State: at.State, Resumed: true}
	if l.turn != "" {
		l.conn.Expect(idPrompt+l.turn, l.turnEnded)
	}
	// Nothing is read until the engine asks for the link's signals. The
	// checkpoint may be older than a turn the last worker started, and the
	// relay sends again everything since: updates, questions and the turn's
	// end would find nobody waiting for them. By the time the engine takes
	// signals it has started that turn again, under the id the relay knows.
	return l, nil
}

// snapshot encodes the link's state. The caller holds l.mu and is, or has
// stopped, the reading goroutine.
func (l *Link) snapshot() json.RawMessage {
	raw, _ := json.Marshal(state{
		Session: l.session, Caps: l.caps, Agent: l.Agent, Turn: l.turn,
		Asked: l.asked, Answered: l.answered, Translator: l.tr.State(), Seed: l.seed, Meter: l.meter,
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

func (l *Link) handshake(ctx context.Context, setup Setup, initialized <-chan reply) error {
	// await waits for the answer to a request and decodes its result.
	await := func(answer <-chan reply, result any) error {
		select {
		case r := <-answer:
			if r.err == nil && result != nil && len(r.raw) > 0 && string(r.raw) != "null" {
				r.err = json.Unmarshal(r.raw, result)
			}
			l.handshakeSeq = r.seq
			return r.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// No fs and no terminal: the harness reads the workspace itself, and
	// edits and commands go through Hands.
	version := setup.ClientVersion
	if version == "" {
		version = "0.0.0" // ACP requires one
	}
	var init acp.InitializeResponse
	err := l.conn.SendAs(idInitialize, acp.MethodInitialize, acp.InitializeRequest{
		ProtocolVersion: acp.ProtocolVersion,
		ClientInfo:      &acp.Implementation{Name: "tars-orchestrator", Title: "TARS", Version: version},
	})
	if err == nil {
		err = await(initialized, &init)
	}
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
	// A harness must take stdio servers; the others it has to offer. A
	// session without one of its servers would start and then lack tools.
	for _, server := range servers {
		mcp := l.caps.MCPCapabilities
		if server.Type == "http" && !mcp.HTTP || server.Type == "sse" && !mcp.SSE {
			return fmt.Errorf("the harness does not take %s MCP servers, which %q is", server.Type, server.Name)
		}
	}
	// request makes a session request and waits for its answer.
	request := func(id, method string, params acp.SessionRequest, result any) error {
		id += ids.New("req")
		answer := l.expect(id)
		if err := l.conn.SendAs(id, method, params); err != nil {
			return err
		}
		return await(answer, result)
	}

	// A session that had a harness before is loaded from that harness's
	// own record. While it loads the harness replays the conversation as
	// updates; they are dropped like any update outside a turn, because the
	// event log has them already.
	var before state
	if len(setup.Rehydrate) > 0 {
		_ = json.Unmarshal(setup.Rehydrate, &before)
	}
	if before.Session != "" && l.caps.LoadSession {
		err := request(idSessionLoad, acp.MethodSessionLoad,
			acp.SessionRequest{SessionID: before.Session, Cwd: setup.Cwd, MCPServers: servers, Meta: setup.Meta}, nil)
		var refused *acp.Error
		switch {
		case err == nil:
			// The harness goes on counting where it was, so the link does
			// too: only what a turn adds to the total it had is the turn's.
			// A turn that was in flight then is not this harness's.
			l.mu.Lock()
			l.session, l.Loaded = before.Session, true
			l.meter = bridge.Meter{Last: before.Meter.Last}
			l.mu.Unlock()
			return l.applyModel(setup.Model, acp.NewSessionResponse{}, await)
		case !errors.As(err, &refused):
			return fmt.Errorf("session/load: %w", err)
		}
		// The harness does not have the session any more. It gets a new
		// one and is told what was said; its count of tokens starts anew.
	}
	var created acp.NewSessionResponse
	if err := request(idSessionNew, acp.MethodSessionNew, acp.SessionRequest{Cwd: setup.Cwd, MCPServers: servers, Meta: setup.Meta}, &created); err != nil {
		if methods := authMethods(init.AuthMethods); len(methods) > 0 {
			// The harness may be asking to be logged in, which nobody
			// here can do for it: it has to come with its login.
			return fmt.Errorf("session/new: %w (the harness offers to authenticate by %s; this orchestrator does not log a harness in)", err, strings.Join(methods, ", "))
		}
		return fmt.Errorf("session/new: %w", err)
	}
	if created.SessionID == "" {
		return errors.New("session/new returned no session id")
	}
	l.session = created.SessionID
	if err := l.applyModel(setup.Model, created, await); err != nil {
		return err
	}
	if len(setup.Rehydrate) > 0 {
		l.seed = setup.Seed
	}
	return nil
}

// applyModel selects model on l.session when requested and not already active.
// It tries session/set_model first and falls back to session/set_config_option
// when the agent reports MethodNotFound.
func (l *Link) applyModel(model string, created acp.NewSessionResponse, await func(<-chan reply, any) error) error {
	if model == "" {
		return nil
	}
	if created.Models != nil && created.Models.CurrentModelID == model {
		return nil
	}
	configID := "model"
	for _, opt := range created.ConfigOptions {
		if opt.Category != "model" && opt.ID != "model" {
			continue
		}
		if opt.ID != "" {
			configID = opt.ID
		}
		if created.Models == nil && len(opt.CurrentValue) > 0 {
			var cur string
			if json.Unmarshal(opt.CurrentValue, &cur) == nil && cur == model {
				return nil
			}
		}
		break
	}
	call := func(idPrefix, method string, params any) error {
		id := idPrefix + ids.New("req")
		answer := l.expect(id)
		if err := l.conn.SendAs(id, method, params); err != nil {
			return err
		}
		return await(answer, nil)
	}
	err := call(idSetModel, acp.MethodSessionSetModel, acp.SetModelRequest{
		SessionID: l.session,
		ModelID:   model,
	})
	var rpcErr *acp.Error
	if errors.As(err, &rpcErr) && rpcErr.Code == acp.CodeMethodNotFound {
		err = call(idSetConfigOption, acp.MethodSessionSetConfigOption, acp.SetConfigOptionRequest{
			SessionID: l.session,
			ConfigID:  configID,
			Value:     model,
		})
	}
	if err != nil {
		return fmt.Errorf("select model %q: %w", model, err)
	}
	return nil
}

// authMethods lists the ids of the ways a harness offers to authenticate.
func authMethods(methods []json.RawMessage) []string {
	var out []string
	for _, raw := range methods {
		var m struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(raw, &m) == nil && m.ID != "" {
			out = append(out, m.ID)
		}
	}
	return out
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

// Signals implements engine.Link. A resumed link starts reading here.
func (l *Link) Signals() <-chan engine.Signal {
	l.read()
	return l.signals
}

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
	if fresh {
		l.meter.Begin()
	}
	if l.seed != "" {
		// Once: the harness remembers it from here on. A prompt sent
		// twice carries it twice under one id, which a relay forwards once.
		prompt = append([]acp.ContentBlock{{Type: "text", Text: l.seed}}, prompt...)
	}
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
	refused := false
	switch {
	case rpc != nil:
		sig.End.Err = &api.RunError{Message: rpc.Message}
	case json.Unmarshal(raw, &res) != nil || res.StopReason == "":
		sig.End.Err = &api.RunError{Message: "The agent ended its turn without a stop reason."}
	default:
		// Only end_turn is a turn that did what it set out to. The others
		// stopped short, and a client must not take them for an answer.
		switch res.StopReason {
		case acp.StopEndTurn:
		case acp.StopCancelled:
			sig.End.Cancelled = true
		case acp.StopRefusal:
			refused = true
			sig.End.Err = &api.RunError{Message: "The agent refused to continue. It will not remember this prompt."}
		case acp.StopMaxTokens:
			sig.End.Err = &api.RunError{Message: "The agent stopped at its limit of tokens, before its turn was done."}
		case acp.StopMaxTurnRequests:
			sig.End.Err = &api.RunError{Message: "The agent stopped at its limit of model requests, before its turn was done."}
		default:
			sig.End.Err = &api.RunError{Message: fmt.Sprintf("The agent ended its turn for a reason this orchestrator does not know: %q.", res.StopReason)}
		}
	}
	if res.Usage != nil {
		// The harness counted the turn itself: that is the turn's usage,
		// whatever running totals said along the way.
		sig.Usage = bridge.Usage(*res.Usage)
	}
	// Whatever a failed or cancelled turn left open is closed with the run.
	sig.Events = l.tr.End(sig.End.Cancelled || sig.End.Err != nil)
	l.mu.Lock()
	l.turn = ""
	l.asked, l.answered = nil, nil // a question dies with its turn
	if rpc == nil && !refused {
		// The harness has it now. A prompt it refused it forgets, and with
		// it the conversation that came ahead of it.
		l.seed = ""
	}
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
		// Nothing is running that the update could belong to. A total of
		// the session's usage still says where the next turn starts from.
		if n.Update.SessionUpdate == acp.UpdateUsage && n.Update.CumulativeUsage != nil {
			l.mu.Lock()
			l.meter.Report(bridge.Usage(*n.Update.CumulativeUsage))
			l.mu.Unlock()
		}
		return
	}
	out := l.tr.Update(n.Update)
	sig := engine.Signal{Events: out.Events}
	if out.SessionTotal != nil {
		// The engine is told what the turn has used, not the session.
		l.mu.Lock()
		sig.Usage = l.meter.Report(out.SessionTotal)
		l.mu.Unlock()
	}
	if len(sig.Events) > 0 || sig.Usage != nil {
		l.send(sig)
	}
}

// Request implements acp.Handler.
func (l *Link) Request(id json.RawMessage, method string, params json.RawMessage) {
	switch method {
	case acp.MethodRequestPermission:
		var req acp.PermissionRequest
		if err := json.Unmarshal(params, &req); err != nil {
			_ = l.conn.RespondError(id, acp.CodeInvalidParams, "malformed permission request: "+err.Error())
			return
		}
		if len(req.Options) == 0 {
			// A question with no answer to choose could only be abandoned.
			_ = l.conn.RespondError(id, acp.CodeInvalidParams, "a permission request needs options to choose from")
			return
		}
		l.mu.Lock()
		busy := l.turn != "" && req.SessionID == l.session
		if busy {
			if l.asked == nil {
				l.asked = map[string][]acp.PermissionOption{}
			}
			l.asked[string(id)] = req.Options
		}
		l.mu.Unlock()
		if !busy {
			// No turn the question could belong to.
			_ = l.conn.Respond(id, acp.PermissionResponse{Outcome: refuse(req.Options)})
			return
		}
		// The request describes its tool call, which may be the first the
		// client hears of it. The run may stop here, so that call and what
		// is being said are closed; other calls are not the question's.
		var events []agui.Event
		if req.ToolCall.ToolCallID != "" {
			call := req.ToolCall
			call.SessionUpdate = acp.UpdateToolCallMore
			events = l.tr.Update(call).Events
		}
		events = append(events, l.tr.Suspend(req.ToolCall.ToolCallID)...)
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
	// A request always has options, so an answer is always one of them.
	optionID := map[string]any{"type": "string", "oneOf": choices}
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

// Abandon gives up the turn in flight on behalf of an engine that will not
// answer its questions any more: each one still open is answered as
// cancelled, which is what ACP owes them, and the agent is asked to stop.
// The turn's end arrives as a signal like any other; until then the link
// takes no new turn. It does nothing between turns.
func (l *Link) Abandon(context.Context) error {
	l.mu.Lock()
	if l.turn == "" {
		l.mu.Unlock()
		return nil
	}
	var open []string
	for id := range l.asked {
		if _, done := l.answered[id]; !done {
			open = append(open, id)
			if l.answered == nil {
				l.answered = map[string]acp.PermissionOutcome{}
			}
			l.answered[id] = acp.PermissionOutcome{Outcome: "cancelled"}
		}
	}
	l.mu.Unlock()
	err := l.conn.Notify(acp.MethodSessionCancel, acp.CancelNotification{SessionID: l.session})
	for _, id := range open {
		err = errors.Join(err, l.conn.Respond(json.RawMessage(id), acp.PermissionResponse{Outcome: acp.PermissionOutcome{Outcome: "cancelled"}}))
	}
	return err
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

// Seed renders a conversation as text for a harness that starts without
// it. It is a poor substitute for the harness's own record: tool results
// and whatever the harness kept to itself are not in it, and of a long
// conversation only the end, up to MaxSeed bytes.
func Seed(messages []agui.Message) string {
	// Newest first, until the room is used up.
	var kept []string
	room, cut := MaxSeed, false
	for i := len(messages) - 1; i >= 0; i-- {
		m := messages[i]
		if m.Role != "user" && m.Role != "assistant" {
			continue
		}
		text := seedText(m.Content)
		if strings.TrimSpace(text) == "" {
			continue
		}
		entry := fmt.Sprintf("[%s]\n%s\n\n", m.Role, text)
		if len(entry) > room {
			cut = true
			if len(kept) == 0 {
				// The last message alone is too long: its end is kept.
				kept = append(kept, fmt.Sprintf("[%s]\n%s\n\n", m.Role, tail(text, room)))
			}
			break
		}
		room -= len(entry)
		kept = append(kept, entry)
	}
	if len(kept) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString(SeedPreamble + "\n\n")
	if cut {
		b.WriteString(SeedOmission + "\n\n")
	}
	for i := len(kept) - 1; i >= 0; i-- {
		b.WriteString(kept[i])
	}
	b.WriteString("The conversation continues with the next message.")
	return b.String()
}

// seedText is the text of a message's content, which is a string or a list
// of parts. A part that is not text leaves a note that it was there.
func seedText(content json.RawMessage) string {
	if text, ok := agui.TextOf(content); ok {
		return text
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(content, &parts) != nil {
		return ""
	}
	var out []string
	for _, p := range parts {
		switch {
		case p.Type == "text":
			if p.Text != "" {
				out = append(out, p.Text)
			}
		case p.Type != "":
			out = append(out, "["+p.Type+"]")
		}
	}
	return strings.Join(out, "\n")
}

// tail is the end of s, at most n bytes of it, cut between characters.
func tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	s = s[len(s)-n:]
	for len(s) > 0 && !utf8.RuneStart(s[0]) {
		s = s[1:]
	}
	return s
}

const (
	// SeedPreamble opens a seed.
	SeedPreamble = "This session was restored without your earlier context. The conversation so far, without tool calls and their results:"
	// SeedOmission stands where a seed leaves out the older part.
	SeedOmission = "[The earlier part of the conversation is left out.]"
	// MaxSeed bounds the conversation in a seed, in bytes. The seed is
	// stored with the session and sent ahead of a prompt: it must fit both,
	// and a harness's context besides.
	MaxSeed = 256 << 10
)
