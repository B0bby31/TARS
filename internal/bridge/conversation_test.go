package bridge

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
)

// list is a MessageStore over a slice.
type list struct{ messages []store.Message }

func (l *list) MessageIndex() ([]store.MessageRef, error) {
	refs := make([]store.MessageRef, len(l.messages))
	for i, m := range l.messages {
		refs[i] = store.RefOf(m.Message)
	}
	return refs, nil
}

func (l *list) InsertMessage(m store.Message, after string) error {
	at := len(l.messages)
	for i := range l.messages {
		if after != "" && l.messages[i].Message.ID == after {
			at = i + 1
		}
	}
	l.messages = append(l.messages[:at], append([]store.Message{m}, l.messages[at:]...)...)
	return nil
}

func (l *list) UpdateMessage(id string, mutate func(*agui.Message)) error {
	for i := range l.messages {
		if l.messages[i].Message.ID == id {
			mutate(&l.messages[i].Message)
			return nil
		}
	}
	return store.ErrNotFound
}

func (l *list) String() string {
	var out []string
	for _, m := range l.messages {
		text, _ := agui.TextOf(m.Message.Content)
		s := m.Message.Role + ":" + m.Message.ID + "=" + text
		for _, c := range m.Message.ToolCalls {
			s += fmt.Sprintf("[%s %s %s]", c.ID, c.Function.Name, c.Function.Arguments)
		}
		out = append(out, s)
	}
	return strings.Join(out, " | ")
}

func apply(t *testing.T, l *list, events ...agui.Event) {
	t.Helper()
	r, err := NewReducer(l)
	if err != nil {
		t.Fatal(err)
	}
	for i := range events {
		if err := r.Apply(int64(i+1), "run", &events[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Flush(); err != nil {
		t.Fatal(err)
	}
}

func TestReducerFollowsClientRules(t *testing.T) {
	l := &list{}
	apply(t, l,
		agui.Event{Type: agui.EventTypeReasoningMessageStart, MessageID: "r1", Role: "reasoning"},
		agui.Event{Type: agui.EventTypeReasoningMessageContent, MessageID: "r1", Delta: agui.Text("why")},
		agui.Event{Type: agui.EventTypeTextMessageStart, MessageID: "a1", Role: "assistant"},
		agui.Event{Type: agui.EventTypeTextMessageContent, MessageID: "a1", Delta: agui.Text("I will ")},
		agui.Event{Type: agui.EventTypeTextMessageContent, MessageID: "a1", Delta: agui.Text("look")},
		// A call under an existing assistant message joins it.
		agui.Event{Type: agui.EventTypeToolCallStart, ToolCallID: "c1", ToolCallName: "read", ParentMessageID: "a1"},
		agui.Event{Type: agui.EventTypeToolCallArgs, ToolCallID: "c1", Delta: agui.Text(`{"p":`)},
		agui.Event{Type: agui.EventTypeToolCallArgs, ToolCallID: "c1", Delta: agui.Text(`1}`)},
		// A call with no parent becomes its own assistant message.
		agui.Event{Type: agui.EventTypeToolCallStart, ToolCallID: "c2", ToolCallName: "list"},
		// A call naming a parent that does not exist creates it.
		agui.Event{Type: agui.EventTypeToolCallStart, ToolCallID: "c3", ToolCallName: "grep", ParentMessageID: "a9"},
		agui.Event{Type: agui.EventTypeTextMessageStart, MessageID: "a2", Role: "assistant"},
		agui.Event{Type: agui.EventTypeTextMessageContent, MessageID: "a2", Delta: agui.Text("done")},
		// Results go directly behind their call, not at the end.
		agui.Event{Type: agui.EventTypeToolCallResult, ToolCallID: "c2", MessageID: "t2", Content: agui.Text("two")},
		agui.Event{Type: agui.EventTypeToolCallResult, ToolCallID: "c1", MessageID: "t1", Content: agui.Text("one")},
		// Activity is not part of the conversation.
		agui.Event{Type: agui.EventTypeActivitySnapshot, MessageID: "plan", ActivityType: "plan", Content: json.RawMessage(`{}`)},
	)
	want := `reasoning:r1=why | assistant:a1=I will look[c1 read {"p":1}] | tool:t1=one | assistant:c2=[c2 list ] | tool:t2=two | assistant:a9=[c3 grep ] | assistant:a2=done`
	if got := l.String(); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}

	// A later transaction continues from what is stored.
	apply(t, l,
		agui.Event{Type: agui.EventTypeTextMessageContent, MessageID: "a2", Delta: agui.Text(" and dusted")},
		agui.Event{Type: agui.EventTypeToolCallResult, ToolCallID: "c3", MessageID: "t3", Content: agui.Text("three")},
		agui.Event{Type: agui.EventTypeTextMessageStart, MessageID: "a2", Role: "assistant"},
	)
	want = `reasoning:r1=why | assistant:a1=I will look[c1 read {"p":1}] | tool:t1=one | assistant:c2=[c2 list ] | tool:t2=two | assistant:a9=[c3 grep ] | tool:t3=three | assistant:a2=done and dusted`
	if got := l.String(); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

func TestOpenAdmitAndCloseAll(t *testing.T) {
	var o Open
	ok := func(ev agui.Event) {
		t.Helper()
		if err := o.Admit(&ev); err != nil {
			t.Fatal(err)
		}
	}
	bad := func(ev agui.Event) {
		t.Helper()
		if err := o.Admit(&ev); err == nil {
			t.Fatalf("%s was admitted", ev.Type)
		}
	}
	bad(agui.Event{Type: agui.EventTypeTextMessageContent, MessageID: "m", Delta: agui.Text("x")})
	ok(agui.Event{Type: agui.EventTypeReasoningStart, MessageID: "r"})
	ok(agui.Event{Type: agui.EventTypeReasoningMessageStart, MessageID: "r"})
	ok(agui.Event{Type: agui.EventTypeTextMessageStart, MessageID: "m"})
	bad(agui.Event{Type: agui.EventTypeTextMessageStart, MessageID: "m"})
	ok(agui.Event{Type: agui.EventTypeToolCallStart, ToolCallID: "t", ToolCallName: "x"})
	bad(agui.Event{Type: agui.EventTypeToolCallStart, ToolCallID: "u"})
	bad(agui.Event{Type: agui.EventTypeToolCallEnd, ToolCallID: "u"})
	bad(agui.Event{Type: agui.EventTypeToolCallResult, ToolCallID: "t", MessageID: "x", Content: json.RawMessage(`{"a":1}`)})
	bad(agui.Event{Type: agui.EventTypeRunFinished})
	bad(agui.Event{Type: agui.EventTypeStateSnapshot})

	// The record survives a round trip, as it does between writers.
	raw, _ := json.Marshal(o)
	var restored Open
	if err := json.Unmarshal(raw, &restored); err != nil {
		t.Fatal(err)
	}
	var types []string
	for _, c := range restored.CloseAll(42) {
		types = append(types, string(c.Type))
		var fields map[string]any
		if err := json.Unmarshal(c.Payload, &fields); err != nil || fields["timestamp"] != float64(42) {
			t.Fatalf("closing event %s: %v", c.Payload, err)
		}
	}
	if got := strings.Join(types, " "); got != "TOOL_CALL_END TEXT_MESSAGE_END REASONING_MESSAGE_END REASONING_END" {
		t.Fatal(got)
	}
	if !restored.Empty() {
		t.Fatal("not empty after CloseAll")
	}
}
