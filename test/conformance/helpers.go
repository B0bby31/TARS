package conformance

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// newID returns an identifier no other check or earlier run of the suite uses.
func newID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "conf-" + prefix + "-" + hex.EncodeToString(b[:])
}

type object = map[string]any

func userMessage(id, text string) object {
	return object{"id": id, "role": "user", "content": text}
}

// say is a prompt that makes a scripted agent answer with text.
func say(text string) string {
	return fakeharness.Script{Steps: []fakeharness.Step{{Say: text}}}.Prompt("")
}

func script(steps ...fakeharness.Step) string {
	return fakeharness.Script{Steps: steps}.Prompt("")
}

// runInput builds a RunAgentInput. session, when not nil, becomes
// forwardedProps.session.
func runInput(thread, run string, messages []any, session object) object {
	body := object{"threadId": thread, "runId": run, "protocolVersion": "1.0", "messages": messages}
	if session != nil {
		body["forwardedProps"] = object{"session": session}
	}
	return body
}

// event is one AG-UI event from a stream.
type event struct {
	Seq    int64
	Type   agui.EventType
	Fields object
	Raw    []byte
}

func (ev event) str(field string) string {
	s, _ := ev.Fields[field].(string)
	return s
}

func (ev event) terminal() bool {
	return ev.Type == agui.EventTypeRunFinished || ev.Type == agui.EventTypeRunError
}

func (ev event) outcome() string {
	o, _ := ev.Fields["outcome"].(object)
	s, _ := o["type"].(string)
	return s
}

// event validates a frame of a session stream.
func (e *Env) event(f Frame) (event, error) {
	seq, err := f.Seq()
	if err != nil {
		return event{}, err
	}
	if f.Event != "message" {
		return event{}, fmt.Errorf("frame %d has event %q, want \"message\"", seq, f.Event)
	}
	if err := e.Contract.ValidateAGUI("Event", f.Data); err != nil {
		return event{}, fmt.Errorf("frame %d is not a valid AG-UI event: %w: %s", seq, err, truncate(f.Data))
	}
	ev := event{Seq: seq, Raw: f.Data}
	if err := json.Unmarshal(f.Data, &ev.Fields); err != nil {
		return event{}, err
	}
	ev.Type = agui.EventType(ev.str("type"))
	return ev, nil
}

// read collects events until stop says so or the server ends the stream. It
// checks that sequence numbers strictly increase. ended reports the latter.
func (e *Env) read(s *Stream, stop func(event) bool) (events []event, ended bool, err error) {
	deadline := time.Now().Add(e.Patience)
	last := int64(-1)
	for {
		f, err := s.Next(time.Until(deadline))
		if errors.Is(err, ErrStreamEnded) {
			return events, true, nil
		}
		if err != nil {
			return events, false, err
		}
		ev, err := e.event(f)
		if err != nil {
			return events, false, err
		}
		if ev.Seq <= last {
			return events, false, fmt.Errorf("sequence numbers do not increase: %d after %d", ev.Seq, last)
		}
		last = ev.Seq
		events = append(events, ev)
		if stop != nil && stop(ev) {
			return events, false, nil
		}
	}
}

// runStream posts a run over the AG-UI HTTP-SSE binding and returns its
// events, having checked that they form one well-ordered run and that the
// server closes the stream after the terminal event.
func (e *Env) runStream(ctx context.Context, body any, opts ...RequestOption) ([]event, error) {
	s, res, err := e.Open(ctx, http.MethodPost, "/v1/sessions", body, opts...)
	if err != nil {
		return nil, err
	}
	if res != nil {
		return nil, fmt.Errorf("POST /v1/sessions answered %d %s: %s", res.Status, res.ErrorCode(), truncate(res.Body))
	}
	defer s.Close()
	events, ended, err := e.read(s, nil)
	if err != nil {
		return events, err
	}
	if !ended {
		return events, errors.New("the stream did not end")
	}
	if err := wellOrdered(events); err != nil {
		return events, err
	}
	if len(events) == 0 || !events[len(events)-1].terminal() {
		return events, errors.New("the stream ended without a terminal event")
	}
	runs := 0
	for _, ev := range events {
		if ev.terminal() {
			runs++
		}
	}
	if runs != 1 {
		return events, fmt.Errorf("the stream carried %d terminal events, want 1", runs)
	}
	return events, nil
}

// wellOrdered applies the ordering rules AG-UI clients enforce.
func wellOrdered(events []event) error {
	inRun, errored := false, false
	open := map[string]map[string]bool{"text": {}, "tool": {}, "reasoning": {}, "span": {}}
	begin := func(kind, id string, ev event) error {
		if open[kind][id] {
			return fmt.Errorf("seq %d: %s opens %q, which is already open", ev.Seq, ev.Type, id)
		}
		open[kind][id] = true
		return nil
	}
	need := func(kind, id string, ev event) error {
		if !open[kind][id] {
			return fmt.Errorf("seq %d: %s refers to %q, which is not open", ev.Seq, ev.Type, id)
		}
		return nil
	}
	for _, ev := range events {
		if ev.Type == agui.EventTypeRunStarted {
			if inRun {
				return fmt.Errorf("seq %d: RUN_STARTED inside a run", ev.Seq)
			}
			inRun, errored = true, false
			continue
		}
		if ev.Type == agui.EventTypeRunError {
			// Allowed at any time, also as a run's only event.
			inRun, errored = false, true
			for _, ids := range open {
				clear(ids)
			}
			continue
		}
		if !inRun {
			if errored {
				return fmt.Errorf("seq %d: %s after RUN_ERROR", ev.Seq, ev.Type)
			}
			return fmt.Errorf("seq %d: %s outside a run", ev.Seq, ev.Type)
		}
		var err error
		id, call := ev.str("messageId"), ev.str("toolCallId")
		switch ev.Type {
		case agui.EventTypeRunFinished:
			for kind, ids := range open {
				for id := range ids {
					return fmt.Errorf("seq %d: RUN_FINISHED while %s %q is still open", ev.Seq, kind, id)
				}
			}
			inRun = false
		case agui.EventTypeTextMessageStart:
			err = begin("text", id, ev)
		case agui.EventTypeTextMessageContent:
			err = need("text", id, ev)
		case agui.EventTypeTextMessageEnd:
			err = need("text", id, ev)
			delete(open["text"], id)
		case agui.EventTypeToolCallStart:
			err = begin("tool", call, ev)
		case agui.EventTypeToolCallArgs:
			err = need("tool", call, ev)
		case agui.EventTypeToolCallEnd:
			err = need("tool", call, ev)
			delete(open["tool"], call)
		case agui.EventTypeReasoningStart:
			err = begin("span", id, ev)
		case agui.EventTypeReasoningEnd:
			err = need("span", id, ev)
			delete(open["span"], id)
		case agui.EventTypeReasoningMessageStart:
			err = begin("reasoning", id, ev)
		case agui.EventTypeReasoningMessageContent:
			err = need("reasoning", id, ev)
		case agui.EventTypeReasoningMessageEnd:
			err = need("reasoning", id, ev)
			delete(open["reasoning"], id)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// types lists event types, for messages.
func types(events []event) []agui.EventType {
	out := make([]agui.EventType, len(events))
	for i, ev := range events {
		out[i] = ev.Type
	}
	return out
}

// text joins the deltas of every text message in the events.
func text(events []event) string {
	out := ""
	for _, ev := range events {
		if ev.Type == agui.EventTypeTextMessageContent {
			out += ev.str("delta")
		}
	}
	return out
}

// find returns the first event of a type.
func find(events []event, typ agui.EventType) (event, bool) {
	for _, ev := range events {
		if ev.Type == typ {
			return ev, true
		}
	}
	return event{}, false
}

// submit posts a run in JSON mode.
func (e *Env) submit(ctx context.Context, body any, opts ...RequestOption) (api.SessionAndRun, error) {
	var out api.SessionAndRun
	opts = append([]RequestOption{WithHeader("Accept", "application/json")}, opts...)
	res, err := e.Do(ctx, http.MethodPost, "/v1/sessions", body, opts...)
	if err := expectStatus(res, err, http.StatusAccepted); err != nil {
		return out, err
	}
	return out, res.Decode(&out)
}

func (e *Env) session(ctx context.Context, id string) (api.Session, error) {
	var out api.Session
	res, err := e.Get(ctx, "/v1/sessions/"+id)
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return out, err
	}
	return out, res.Decode(&out)
}

func (e *Env) run(ctx context.Context, session, run string) (api.Run, error) {
	var out api.Run
	res, err := e.Get(ctx, "/v1/sessions/"+session+"/runs/"+run)
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return out, err
	}
	return out, res.Decode(&out)
}

func (e *Env) messages(ctx context.Context, session string) (api.MessagesSnapshot, error) {
	var out api.MessagesSnapshot
	res, err := e.Get(ctx, "/v1/sessions/"+session+"/messages")
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return out, err
	}
	return out, res.Decode(&out)
}

// history returns the session's canonical messages followed by more, ready
// to be the messages of the next run.
func (e *Env) history(ctx context.Context, session string, more ...any) ([]any, error) {
	snapshot, err := e.messages(ctx, session)
	if err != nil {
		return nil, err
	}
	out := make([]any, 0, len(snapshot.Messages)+len(more))
	for _, m := range snapshot.Messages {
		out = append(out, m)
	}
	return append(out, more...), nil
}

// eventually polls until ok returns true.
func (e *Env) eventually(ctx context.Context, what string, ok func() (bool, error)) error {
	deadline := time.Now().Add(e.Patience)
	for {
		done, err := ok()
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for %s", what)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// sessionStatus waits for the session to reach a status.
func (e *Env) sessionStatus(ctx context.Context, id string, want api.SessionStatus) (api.Session, error) {
	var s api.Session
	err := e.eventually(ctx, fmt.Sprintf("session %s to be %s", id, want), func() (bool, error) {
		var err error
		s, err = e.session(ctx, id)
		return s.Status == want, err
	})
	if err != nil {
		return s, fmt.Errorf("%w (it is %s)", err, s.Status)
	}
	return s, nil
}

// runDone waits for a run to leave queued and running.
func (e *Env) runDone(ctx context.Context, session, run string) (api.Run, error) {
	var r api.Run
	err := e.eventually(ctx, "run "+run+" to finish", func() (bool, error) {
		var err error
		r, err = e.run(ctx, session, run)
		return r.Status != api.RunStatusQueued && r.Status != api.RunStatusRunning, err
	})
	return r, err
}

// closeSession closes a session and ignores the outcome; checks use it to
// tidy up.
func (e *Env) closeSession(ctx context.Context, id string) {
	_, _ = e.Do(context.WithoutCancel(ctx), http.MethodPost, "/v1/sessions/"+id+"/close", nil)
}
