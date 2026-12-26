// Package inprocess is a runtime whose agents are goroutines playing
// fake-harness scripts. It lets the API run with no sandbox and no harness.
package inprocess

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/internal/ids"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// Runtime starts one scripted agent per session.
type Runtime struct {
	// Attach receives each agent's link; it is engine.Engine.Attach.
	Attach func(ctx context.Context, sessionID string, link engine.Link) error
	// StartDelay postpones each attach, for tests of the starting state.
	StartDelay time.Duration
	// FailStart makes provisioning fail for these session ids.
	FailStart func(sessionID string) error

	mu    sync.Mutex
	links map[string]*link
}

// Provision implements engine.Runtime.
func (r *Runtime) Provision(ctx context.Context, s *store.Session) error {
	if r.FailStart != nil {
		if err := r.FailStart(s.ID); err != nil {
			return err
		}
	}
	if r.StartDelay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.StartDelay):
		}
	}
	l := &link{signals: make(chan engine.Signal, 16), closed: make(chan struct{})}
	r.mu.Lock()
	if r.links == nil {
		r.links = map[string]*link{}
	}
	r.links[s.ID] = l
	r.mu.Unlock()
	return r.Attach(ctx, s.ID, l)
}

// Release implements engine.Runtime.
func (r *Runtime) Release(_ context.Context, sessionID string) error {
	r.mu.Lock()
	l := r.links[sessionID]
	delete(r.links, sessionID)
	r.mu.Unlock()
	if l != nil {
		l.Close()
	}
	return nil
}

// link is one scripted agent.
type link struct {
	signals   chan engine.Signal
	closed    chan struct{}
	closeOnce sync.Once

	mu     sync.Mutex
	cancel chan struct{} // closed to cancel the turn in flight
	busy   bool
}

func (l *link) Signals() <-chan engine.Signal { return l.signals }

func (l *link) Close() { l.closeOnce.Do(func() { close(l.closed) }) }

func (l *link) Cancel(context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cancel != nil {
		select {
		case <-l.cancel:
		default:
			close(l.cancel)
		}
	}
	return nil
}

func (l *link) StartTurn(_ context.Context, turn engine.Turn) error {
	var prompt []string
	for _, m := range turn.Messages {
		if text, ok := agui.TextOf(m.Content); ok && m.Role == "user" {
			prompt = append(prompt, text)
		}
	}
	text := strings.Join(prompt, "\n")
	script, found, err := fakeharness.Extract(text)
	if err != nil {
		return err
	}
	if !found {
		script = fakeharness.Echo(text)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.busy {
		return errors.New("a turn is already in flight")
	}
	l.busy = true
	l.cancel = make(chan struct{})
	go l.play(script, l.cancel)
	return nil
}

// errCrash ends a turn by losing the agent.
var errCrash = errors.New("the agent crashed")

// turn is the state of one script run.
type turn struct {
	l            *link
	cancel       chan struct{}
	ignoreCancel bool
	// text is the id of the text message in progress.
	text string
}

func (l *link) play(script fakeharness.Script, cancel chan struct{}) {
	t := &turn{l: l, cancel: cancel}
	end, err := t.run(script.Steps)
	l.mu.Lock()
	l.busy = false
	l.mu.Unlock()
	if err != nil {
		l.send(engine.Signal{Err: err})
		return
	}
	l.send(engine.Signal{End: end})
}

func (l *link) send(sig engine.Signal) bool {
	select {
	case l.signals <- sig:
		return true
	case <-l.closed:
		return false
	}
}

func (t *turn) emit(events ...agui.Event) { t.l.send(engine.Signal{Events: events}) }

func (t *turn) cancelled() bool {
	if t.ignoreCancel {
		return false
	}
	select {
	case <-t.cancel:
		return true
	default:
		return false
	}
}

// wait sleeps for d, or until cancelled when d is negative. It reports
// whether the turn was cancelled or the link closed.
func (t *turn) wait(d time.Duration) (stopped bool) {
	var timer <-chan time.Time
	if d >= 0 {
		timer = time.After(d)
	}
	cancel := t.cancel
	if t.ignoreCancel {
		cancel = nil
	}
	select {
	case <-timer:
		return false
	case <-cancel:
		return true
	case <-t.l.closed:
		return true
	}
}

// closeText ends the text message in progress, as the ACP translator does
// when something other than more text arrives.
func (t *turn) closeText() {
	if t.text != "" {
		t.emit(agui.Event{Type: agui.EventTypeTextMessageEnd, MessageID: t.text})
		t.text = ""
	}
}

// run plays the script. Like the fake harness, it acts on every member a
// step sets, in a fixed order. A cancelled turn leaves its text message open
// for the engine to close.
func (t *turn) run(steps []fakeharness.Step) (*engine.TurnEnd, error) {
	stopped := &engine.TurnEnd{Cancelled: true}
	for _, step := range steps {
		if t.cancelled() {
			return stopped, nil
		}
		if step.IgnoreCancel {
			t.ignoreCancel = true
		}
		if step.Think != "" {
			t.closeText()
			id := step.MessageID
			if id == "" {
				id = ids.New("rsn")
			}
			t.emit(
				agui.Event{Type: agui.EventTypeReasoningStart, MessageID: id},
				agui.Event{Type: agui.EventTypeReasoningMessageStart, MessageID: id, Role: "reasoning"},
				agui.Event{Type: agui.EventTypeReasoningMessageContent, MessageID: id, Delta: agui.Text(step.Think)},
				agui.Event{Type: agui.EventTypeReasoningMessageEnd, MessageID: id},
				agui.Event{Type: agui.EventTypeReasoningEnd, MessageID: id},
			)
		}
		if step.Say != "" {
			id := step.MessageID
			if id == "" {
				id = t.text
			}
			if id == "" {
				id = ids.New("msg")
			}
			if id != t.text {
				t.closeText()
				t.text = id
				t.emit(agui.Event{Type: agui.EventTypeTextMessageStart, MessageID: id, Role: "assistant"})
			}
			for _, chunk := range split(step.Say, step.Chunks) {
				t.emit(agui.Event{Type: agui.EventTypeTextMessageContent, MessageID: id, Delta: agui.Text(chunk)})
			}
		}
		if step.Plan != nil {
			content, _ := json.Marshal(map[string]any{"entries": step.Plan})
			t.emit(agui.Event{Type: agui.EventTypeActivitySnapshot, MessageID: "plan", ActivityType: "plan", Content: content})
		}
		if tool := step.Tool; tool != nil {
			t.closeText()
			name := tool.Name
			if name == "" {
				name = tool.Title
			}
			input := string(tool.Input)
			if input == "" {
				input = "{}"
			}
			t.emit(
				agui.Event{Type: agui.EventTypeToolCallStart, ToolCallID: tool.ID, ToolCallName: name},
				agui.Event{Type: agui.EventTypeToolCallArgs, ToolCallID: tool.ID, Delta: agui.Text(input)},
			)
			if !tool.Open {
				t.emit(
					agui.Event{Type: agui.EventTypeToolCallEnd, ToolCallID: tool.ID},
					agui.Event{Type: agui.EventTypeToolCallResult, ToolCallID: tool.ID, MessageID: "result-" + tool.ID, Content: agui.Text(tool.Output)},
				)
			}
		}
		if u := step.Usage; u != nil {
			t.l.send(engine.Signal{Usage: []agui.TokenUsage{{
				Model: u.Model, InputTokens: &u.InputTokens, OutputTokens: &u.OutputTokens,
				TotalTokens: agui.Ptr(u.InputTokens + u.OutputTokens),
			}}})
		}
		if step.Result != nil {
			t.l.send(engine.Signal{Result: step.Result})
		}
		if step.Burst != nil {
			t.closeText()
			id := ids.New("msg")
			chunk := agui.Text(strings.Repeat("x", step.Burst.Size))
			t.emit(agui.Event{Type: agui.EventTypeTextMessageStart, MessageID: id, Role: "assistant"})
			for i := 0; i < step.Burst.Count; i++ {
				t.emit(agui.Event{Type: agui.EventTypeTextMessageContent, MessageID: id, Delta: chunk})
			}
			t.emit(agui.Event{Type: agui.EventTypeTextMessageEnd, MessageID: id})
		}
		if step.SleepMs > 0 && t.wait(time.Duration(step.SleepMs)*time.Millisecond) {
			return stopped, nil
		}
		switch {
		case step.Hang:
			t.wait(-1)
			return stopped, nil
		case step.Crash:
			return nil, errCrash
		case step.Fail != nil:
			return &engine.TurnEnd{Err: &api.RunError{Message: step.Fail.Message}}, nil
		case step.Stop != "":
			t.closeText()
			return &engine.TurnEnd{Cancelled: step.Stop == "cancelled"}, nil
		case step.Permission != nil || step.CallTool != nil:
			return &engine.TurnEnd{Err: &api.RunError{Message: "the in-process agent cannot play this script step"}}, nil
		}
	}
	if t.cancelled() {
		return stopped, nil
	}
	t.closeText()
	return &engine.TurnEnd{}, nil
}

// split cuts text into n pieces of near-equal length, on rune boundaries.
func split(text string, n int) []string {
	runes := []rune(text)
	if n <= 1 || len(runes) <= 1 {
		return []string{text}
	}
	n = min(n, len(runes))
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, string(runes[i*len(runes)/n:(i+1)*len(runes)/n]))
	}
	return out
}
