package agui_test

import (
	"encoding/json"
	"testing"

	"github.com/b0bby31/tars/internal/apischema"
	"github.com/b0bby31/tars/pkg/agui"
)

func contract(t *testing.T) *apischema.Contract {
	t.Helper()
	c, err := apischema.Load("")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// Every event built from a generated struct must satisfy the AG-UI schema.
func TestGeneratedEventsValidate(t *testing.T) {
	c := contract(t)
	events := []any{
		agui.RunStartedEvent{ThreadID: "t", RunID: "r", ProtocolVersion: agui.ProtocolVersion,
			Input: &agui.RunAgentInput{ThreadID: "t", RunID: "r", Messages: []agui.Message{{ID: "m1", Role: "user", Content: agui.Text("hi")}}}},
		agui.RunStartedEvent{ThreadID: "t", RunID: "r", Input: &agui.RunAgentInput{ThreadID: "t", RunID: "r"}},
		agui.TextMessageStartEvent{MessageID: "m", Role: agui.TextMessageRoleAssistant},
		agui.TextMessageContentEvent{MessageID: "m", Delta: "x"},
		agui.TextMessageEndEvent{MessageID: "m"},
		agui.ReasoningStartEvent{MessageID: "r1"},
		agui.ReasoningMessageStartEvent{MessageID: "r1"},
		agui.ReasoningMessageContentEvent{MessageID: "r1", Delta: "hm"},
		agui.ReasoningMessageEndEvent{MessageID: "r1"},
		agui.ReasoningEndEvent{MessageID: "r1"},
		agui.ToolCallStartEvent{ToolCallID: "tc", ToolCallName: "run_command", ParentMessageID: "m"},
		agui.ToolCallArgsEvent{ToolCallID: "tc", Delta: `{"a":1}`},
		agui.ToolCallEndEvent{ToolCallID: "tc"},
		agui.ToolCallResultEvent{MessageID: "m2", ToolCallID: "tc", Content: agui.Text("ok")},
		agui.ActivitySnapshotEvent{MessageID: "a1", ActivityType: "plan", Content: map[string]any{"entries": []any{}}},
		agui.RunFinishedEvent{ThreadID: "t", RunID: "r"},
		agui.RunFinishedEvent{ThreadID: "t", RunID: "r", Outcome: &agui.RunFinishedOutcome{Type: "cancelled"}},
		agui.RunFinishedEvent{ThreadID: "t", RunID: "r", Outcome: &agui.RunFinishedOutcome{Type: "interrupt",
			Interrupts: []agui.Interrupt{{ID: "i1", Reason: "tool_approval"}}}},
		agui.RunErrorEvent{Message: "boom", Code: "RUN_TIMEOUT"},
		agui.CustomEvent{Name: "x", Value: json.RawMessage(`null`)},
	}
	for _, ev := range events {
		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.ValidateAGUI("Event", raw); err != nil {
			t.Errorf("%s\n%v", raw, err)
		}
		// The union type must carry every field through a round trip.
		var union agui.Event
		if err := json.Unmarshal(raw, &union); err != nil {
			t.Fatal(err)
		}
		again, err := json.Marshal(union)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.ValidateAGUI("Event", again); err != nil {
			t.Errorf("round trip of %s\n%v", raw, err)
		}
		var a, b map[string]any
		_ = json.Unmarshal(raw, &a)
		_ = json.Unmarshal(again, &b)
		if len(a) != len(b) {
			t.Errorf("round trip changed members: %s → %s", raw, again)
		}
	}
}

func TestMessagesRoundTrip(t *testing.T) {
	c := contract(t)
	messages := []string{
		`{"id":"1","role":"user","content":"hello"}`,
		`{"id":"2","role":"user","content":[{"type":"text","text":"a"},{"type":"image","source":{"type":"url","value":"https://x/y.png"}}]}`,
		`{"id":"3","role":"assistant","content":"hi","toolCalls":[{"id":"tc","type":"function","function":{"name":"f","arguments":"{}"}}]}`,
		`{"id":"4","role":"tool","content":"done","toolCallId":"tc"}`,
		`{"id":"5","role":"reasoning","content":""}`,
		`{"id":"6","role":"activity","activityType":"plan","content":{}}`,
		`{"id":"7","role":"system","content":""}`,
	}
	for _, raw := range messages {
		var m agui.Message
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			t.Fatal(err)
		}
		out, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.ValidateAGUI("Message", out); err != nil {
			t.Errorf("%s → %s\n%v", raw, out, err)
		}
	}
}

func TestTextHelpers(t *testing.T) {
	if s, ok := agui.TextOf(agui.Text(`a "quoted" line`)); !ok || s != `a "quoted" line` {
		t.Fatalf("got %q, %v", s, ok)
	}
	if _, ok := agui.TextOf(json.RawMessage(`[{"type":"text","text":"a"}]`)); ok {
		t.Fatal("a list of parts is not text")
	}
}
