package stream

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
)

func ev(seq int64, typ agui.EventType, fields string) store.Event {
	return store.Event{Seq: seq, RunID: "r", Type: typ, Payload: json.RawMessage(fmt.Sprintf(`{"type":%q,%s}`, typ, fields))}
}

func TestMergerMergesOnlyAdjacentDeltas(t *testing.T) {
	in := []store.Event{
		ev(1, agui.EventTypeTextMessageStart, `"messageId":"m"`),
		ev(2, agui.EventTypeTextMessageContent, `"messageId":"m","delta":"a"`),
		ev(3, agui.EventTypeTextMessageContent, `"messageId":"m","delta":"b"`),
		ev(4, agui.EventTypeToolCallStart, `"toolCallId":"t","toolCallName":"x"`),
		ev(5, agui.EventTypeTextMessageContent, `"messageId":"m","delta":"c"`),
		ev(6, agui.EventTypeToolCallArgs, `"toolCallId":"t","delta":"{"`),
		ev(7, agui.EventTypeToolCallArgs, `"toolCallId":"t","delta":"}"`),
		ev(8, agui.EventTypeTextMessageContent, `"messageId":"n","delta":"d"`),
		ev(9, agui.EventTypeTextMessageContent, `"messageId":"n","delta":"e"`),
	}
	m := &merger{}
	var out []store.Event
	for _, e := range in {
		out = append(out, m.push(e)...)
	}
	out = append(out, m.flush()...)
	var got []string
	for _, e := range out {
		var f struct{ Delta string }
		_ = json.Unmarshal(e.Payload, &f)
		got = append(got, fmt.Sprintf("%d:%s:%s", e.Seq, e.Type, f.Delta))
	}
	want := []string{
		"1:TEXT_MESSAGE_START:", "3:TEXT_MESSAGE_CONTENT:ab", "4:TOOL_CALL_START:", "5:TEXT_MESSAGE_CONTENT:c",
		"7:TOOL_CALL_ARGS:{}", "9:TEXT_MESSAGE_CONTENT:de",
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got  %v\nwant %v", got, want)
	}
	// Each frame id is a safe cursor: no later frame covers an earlier seq.
	for i := 1; i < len(out); i++ {
		if out[i].Seq <= out[i-1].Seq {
			t.Fatalf("frame ids do not increase: %d after %d", out[i].Seq, out[i-1].Seq)
		}
	}
	var nilMerger *merger
	if got := nilMerger.push(in[0]); len(got) != 1 || len(nilMerger.flush()) != 0 {
		t.Fatal("a nil merger must pass events through")
	}
}

func TestWithout(t *testing.T) {
	got := string(without(json.RawMessage(`{"type":"RUN_STARTED","input":{"messages":[]},"runId":"r"}`), "input"))
	if got != `{"runId":"r","type":"RUN_STARTED"}` {
		t.Fatal(got)
	}
}
