package bridge

import (
	"encoding/json"
	"fmt"

	"github.com/b0bby31/tars/pkg/agui"
)

// Open records what a run's events have opened and not yet closed. It is
// stored with the events, so whichever replica ends the run can close
// everything in order.
type Open struct {
	Text              []string `json:"text,omitempty"`
	ToolCalls         []string `json:"toolCalls,omitempty"`
	ReasoningMessages []string `json:"reasoningMessages,omitempty"`
	ReasoningSpans    []string `json:"reasoningSpans,omitempty"`
}

func contains(list []string, id string) bool {
	for _, v := range list {
		if v == id {
			return true
		}
	}
	return false
}

func remove(list []string, id string) []string {
	out := list[:0]
	for _, v := range list {
		if v != id {
			out = append(out, v)
		}
	}
	return out
}

// Empty reports whether nothing is open.
func (o *Open) Empty() bool {
	return len(o.Text)+len(o.ToolCalls)+len(o.ReasoningMessages)+len(o.ReasoningSpans) == 0
}

// Admit checks an agent event against the ordering rules AG-UI clients
// enforce, and records it. A rejected event must not be stored: one bad event
// in the log breaks every later replay.
func (o *Open) Admit(ev *agui.Event) error {
	open := func(list *[]string, id, what string) error {
		if id == "" {
			return fmt.Errorf("%s has no id", ev.Type)
		}
		if contains(*list, id) {
			return fmt.Errorf("%s: %s %q is already open", ev.Type, what, id)
		}
		*list = append(*list, id)
		return nil
	}
	need := func(list []string, id, what string) error {
		if !contains(list, id) {
			return fmt.Errorf("%s: %s %q is not open", ev.Type, what, id)
		}
		return nil
	}
	closeIt := func(list *[]string, id, what string) error {
		if err := need(*list, id, what); err != nil {
			return err
		}
		*list = remove(*list, id)
		return nil
	}
	switch ev.Type {
	case agui.EventTypeTextMessageStart:
		return open(&o.Text, ev.MessageID, "text message")
	case agui.EventTypeTextMessageContent:
		return need(o.Text, ev.MessageID, "text message")
	case agui.EventTypeTextMessageEnd:
		return closeIt(&o.Text, ev.MessageID, "text message")
	case agui.EventTypeToolCallStart:
		if ev.ToolCallName == "" {
			return fmt.Errorf("%s has no toolCallName", ev.Type)
		}
		return open(&o.ToolCalls, ev.ToolCallID, "tool call")
	case agui.EventTypeToolCallArgs:
		return need(o.ToolCalls, ev.ToolCallID, "tool call")
	case agui.EventTypeToolCallEnd:
		return closeIt(&o.ToolCalls, ev.ToolCallID, "tool call")
	case agui.EventTypeToolCallResult:
		if ev.MessageID == "" || ev.ToolCallID == "" {
			return fmt.Errorf("%s needs messageId and toolCallId", ev.Type)
		}
		if _, ok := agui.TextOf(ev.Content); !ok {
			return fmt.Errorf("%s content must be a string", ev.Type)
		}
		return nil
	case agui.EventTypeReasoningStart:
		return open(&o.ReasoningSpans, ev.MessageID, "reasoning span")
	case agui.EventTypeReasoningEnd:
		return closeIt(&o.ReasoningSpans, ev.MessageID, "reasoning span")
	case agui.EventTypeReasoningMessageStart:
		return open(&o.ReasoningMessages, ev.MessageID, "reasoning message")
	case agui.EventTypeReasoningMessageContent:
		return need(o.ReasoningMessages, ev.MessageID, "reasoning message")
	case agui.EventTypeReasoningMessageEnd:
		return closeIt(&o.ReasoningMessages, ev.MessageID, "reasoning message")
	case agui.EventTypeActivitySnapshot, agui.EventTypeActivityDelta:
		if ev.MessageID == "" || ev.ActivityType == "" {
			return fmt.Errorf("%s needs messageId and activityType", ev.Type)
		}
		return nil
	case agui.EventTypeCustom:
		return nil
	default:
		return fmt.Errorf("%s is not an event an agent may emit", ev.Type)
	}
}

// Closing is an event that closes something left open.
type Closing struct {
	Type    agui.EventType
	Payload json.RawMessage
}

// CloseAll returns the events that close everything still open, innermost
// first, and clears the record.
func (o *Open) CloseAll(timestamp int64) []Closing {
	var out []Closing
	add := func(typ agui.EventType, v any) {
		raw, _ := json.Marshal(v)
		out = append(out, Closing{Type: typ, Payload: raw})
	}
	ts := &timestamp
	for i := len(o.ToolCalls) - 1; i >= 0; i-- {
		add(agui.EventTypeToolCallEnd, agui.ToolCallEndEvent{Type: agui.EventTypeToolCallEnd, Timestamp: ts, ToolCallID: o.ToolCalls[i]})
	}
	for i := len(o.Text) - 1; i >= 0; i-- {
		add(agui.EventTypeTextMessageEnd, agui.TextMessageEndEvent{Type: agui.EventTypeTextMessageEnd, Timestamp: ts, MessageID: o.Text[i]})
	}
	for i := len(o.ReasoningMessages) - 1; i >= 0; i-- {
		add(agui.EventTypeReasoningMessageEnd, agui.ReasoningMessageEndEvent{Type: agui.EventTypeReasoningMessageEnd, Timestamp: ts, MessageID: o.ReasoningMessages[i]})
	}
	for i := len(o.ReasoningSpans) - 1; i >= 0; i-- {
		add(agui.EventTypeReasoningEnd, agui.ReasoningEndEvent{Type: agui.EventTypeReasoningEnd, Timestamp: ts, MessageID: o.ReasoningSpans[i]})
	}
	*o = Open{}
	return out
}
