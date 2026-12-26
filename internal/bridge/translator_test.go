package bridge

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/apischema"
	"github.com/b0bby31/tars/pkg/agui"
)

var update = flag.Bool("update", false, "rewrite the translator's golden files")

// TestTranslatorGolden feeds recorded ACP updates through the translator and
// compares the AG-UI events with the golden file beside each input. Every
// event must also be valid AG-UI and admissible in order, and a turn that
// ended normally must leave nothing open.
func TestTranslatorGolden(t *testing.T) {
	schemas, err := apischema.Load("../../docs/api")
	if err != nil {
		t.Fatal(err)
	}
	inputs, _ := filepath.Glob("testdata/translator/*.acp.jsonl")
	if len(inputs) == 0 {
		t.Fatal("no golden inputs")
	}
	for _, in := range inputs {
		name := strings.TrimSuffix(filepath.Base(in), ".acp.jsonl")
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile(in)
			if err != nil {
				t.Fatal(err)
			}
			n := 0
			tr := &Translator{NewID: func(prefix string) string { n++; return fmt.Sprintf("%s-%d", prefix, n) }}
			var got bytes.Buffer
			var open Open
			emit := func(events []agui.Event) {
				for i := range events {
					ev := events[i]
					line, _ := json.Marshal(ev)
					if err := schemas.ValidateAGUI("Event", line); err != nil {
						t.Errorf("not valid AG-UI: %s: %v", line, err)
					}
					if err := open.Admit(&ev); err != nil {
						t.Errorf("out of order: %s: %v", line, err)
					}
					got.Write(line)
					got.WriteByte('\n')
				}
			}
			for _, line := range bytes.Split(bytes.TrimSpace(raw), []byte("\n")) {
				var end struct {
					End string `json:"end"`
				}
				if json.Unmarshal(line, &end) == nil && end.End != "" {
					cancelled := end.End == acp.StopCancelled
					emit(tr.End(cancelled))
					if !cancelled && !open.Empty() {
						t.Errorf("the turn ended with %+v open", open)
					}
					fmt.Fprintf(&got, "{\"end\":%q}\n", end.End)
					open = Open{}
					continue
				}
				var u acp.Update
				if err := json.Unmarshal(line, &u); err != nil {
					t.Fatalf("bad input line %s: %v", line, err)
				}
				out := tr.Update(u)
				emit(out.Events)
				if out.SessionTotal != nil {
					usage, _ := json.Marshal(map[string]any{"sessionTotal": out.SessionTotal})
					got.Write(append(usage, '\n'))
				}
			}
			golden := strings.TrimSuffix(in, ".acp.jsonl") + ".agui.jsonl"
			if *update {
				if err := os.WriteFile(golden, got.Bytes(), 0o644); err != nil {
					t.Fatal(err)
				}
				return
			}
			want, err := os.ReadFile(golden)
			if err != nil {
				t.Fatalf("%v (run with -update to create it)", err)
			}
			if !bytes.Equal(want, got.Bytes()) {
				t.Errorf("translation differs from %s\n--- got\n%s--- want\n%s", golden, got.Bytes(), want)
			}
		})
	}
}

func TestPrompt(t *testing.T) {
	var caps acp.AgentCapabilities
	msg := func(role, content string) agui.Message {
		return agui.Message{ID: "m", Role: role, Content: json.RawMessage(content)}
	}
	blocks, err := Prompt([]agui.Message{
		msg("system", `"Be brief."`),
		msg("assistant", `"client-written, not forwarded"`),
		msg("user", `"hello"`),
		msg("user", `[{"type":"text","text":"look"},{"type":"image","source":{"type":"url","value":"https://example.com/a.png","mimeType":"image/png"}}]`),
		msg("user", `""`),
	}, caps)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(blocks)
	want := `[{"type":"text","text":"Be brief."},{"type":"text","text":"hello"},{"type":"text","text":"look"},{"type":"resource_link","mimeType":"image/png","uri":"https://example.com/a.png","name":"https://example.com/a.png"}]`
	if string(got) != want {
		t.Errorf("prompt = %s", got)
	}

	inline := msg("user", `[{"type":"image","source":{"type":"data","value":"AAAA","mimeType":"image/png"}}]`)
	if _, err := Prompt([]agui.Message{inline}, caps); err == nil {
		t.Error("an inline image was accepted for an agent that takes none")
	}
	caps.PromptCapabilities.Image = true
	blocks, err = Prompt([]agui.Message{inline}, caps)
	if err != nil || len(blocks) != 1 || blocks[0].Type != "image" || blocks[0].Data != "AAAA" {
		t.Errorf("inline image: %+v %v", blocks, err)
	}
	if _, err := Prompt([]agui.Message{msg("assistant", `"only this"`)}, caps); err == nil {
		t.Error("a run with nothing to forward was accepted")
	}
}

// types lists the events' types with the tool call each is about.
func types(events []agui.Event) string {
	var out []string
	for _, ev := range events {
		s := string(ev.Type)
		if ev.ToolCallID != "" {
			s += ":" + ev.ToolCallID
		}
		if ev.Type == agui.EventTypeToolCallArgs || ev.Type == agui.EventTypeToolCallResult {
			text, _ := agui.TextOf(ev.Delta)
			if ev.Type == agui.EventTypeToolCallResult {
				text, _ = agui.TextOf(ev.Content)
			}
			s += "=" + text
		}
		out = append(out, s)
	}
	return strings.Join(out, " ")
}

func toolUpdate(kind, id, status, input string) acp.Update {
	u := acp.Update{SessionUpdate: kind, ToolCallID: id, Title: "Run", Status: status}
	if input != "" {
		u.RawInput = json.RawMessage(input)
	}
	return u
}

// TestSuspendLeavesOtherToolCallsAlone: a question about one tool call
// settles that call's arguments and nobody else's. A second call announced
// beside it still gets its real input, as it does when its own question
// follows.
func TestSuspendLeavesOtherToolCallsAlone(t *testing.T) {
	var tr Translator
	tr.Update(toolUpdate(acp.UpdateToolCall, "tc1", acp.ToolPending, `{}`))
	tr.Update(toolUpdate(acp.UpdateToolCall, "tc2", acp.ToolPending, `{}`))
	// The first question: its own call comes with its input.
	got := tr.Update(toolUpdate(acp.UpdateToolCallMore, "tc1", acp.ToolPending, `{"cmd":"one"}`)).Events
	got = append(got, tr.Suspend("tc1")...)
	if want := `TOOL_CALL_START:tc1 TOOL_CALL_ARGS:tc1={"cmd":"one"} TOOL_CALL_END:tc1`; types(got) != want {
		t.Fatalf("the first question emitted %s, want %s", types(got), want)
	}
	// The second, a moment later.
	got = tr.Update(toolUpdate(acp.UpdateToolCallMore, "tc2", acp.ToolPending, `{"cmd":"two"}`)).Events
	got = append(got, tr.Suspend("tc2")...)
	if want := `TOOL_CALL_START:tc2 TOOL_CALL_ARGS:tc2={"cmd":"two"} TOOL_CALL_END:tc2`; types(got) != want {
		t.Fatalf("the second question emitted %s, want %s", types(got), want)
	}
	// A question about a call that came with no input settles it as empty,
	// and one that names no call settles none.
	tr.Update(toolUpdate(acp.UpdateToolCall, "tc3", acp.ToolPending, ""))
	tr.Update(toolUpdate(acp.UpdateToolCall, "tc4", acp.ToolPending, ""))
	if got := types(tr.Suspend("tc3")); got != `TOOL_CALL_START:tc3 TOOL_CALL_ARGS:tc3={} TOOL_CALL_END:tc3` {
		t.Fatalf("a question about a call without input emitted %s", got)
	}
	if got := tr.Suspend(""); len(got) != 0 {
		t.Fatalf("a question about no call emitted %s", types(got))
	}
}

// TestToolCallIsPublishedWhole: a run can stop at a question while another
// call still waits for its input. Nothing of that call may be in the run,
// which would have to close it without arguments; it is published whole
// when its input comes, also by the translator of another replica, and
// text said meanwhile is closed ahead of it.
func TestToolCallIsPublishedWhole(t *testing.T) {
	var tr Translator
	var open Open
	admit := func(events []agui.Event) []agui.Event {
		t.Helper()
		for i := range events {
			if err := open.Admit(&events[i]); err != nil {
				t.Fatal(err)
			}
		}
		return events
	}
	got := tr.Update(toolUpdate(acp.UpdateToolCall, "a", acp.ToolPending, `{}`)).Events
	got = append(got, tr.Update(toolUpdate(acp.UpdateToolCall, "b", acp.ToolPending, `{}`)).Events...)
	if len(got) != 0 {
		t.Fatalf("calls without their input were published: %s", types(got))
	}
	if got := types(admit(tr.Suspend("a"))); got != `TOOL_CALL_START:a TOOL_CALL_ARGS:a={} TOOL_CALL_END:a` {
		t.Fatalf("the question emitted %s", got)
	}
	if !open.Empty() {
		t.Fatalf("the run would stop with %+v open", open)
	}

	// The run ends here and another begins, perhaps on another replica.
	open = Open{}
	var next Translator
	if err := next.Restore(tr.State()); err != nil {
		t.Fatal(err)
	}
	admit(next.Update(acp.Update{SessionUpdate: acp.UpdateAgentMessage, Content: json.RawMessage(`{"type":"text","text":"now b"}`)}).Events)
	got = admit(next.Update(toolUpdate(acp.UpdateToolCallMore, "b", acp.ToolInProgress, `{"cmd":"two"}`)).Events)
	if want := `TEXT_MESSAGE_END TOOL_CALL_START:b TOOL_CALL_ARGS:b={"cmd":"two"} TOOL_CALL_END:b`; types(got) != want {
		t.Fatalf("the input emitted %s, want %s", types(got), want)
	}
	if got[1].ToolCallName != "Run" {
		t.Fatalf("the call is named %q", got[1].ToolCallName)
	}
	got = admit(next.Update(toolUpdate(acp.UpdateToolCallMore, "b", acp.ToolCompleted, `{"cmd":"late"}`)).Events)
	got = append(got, admit(next.Update(toolUpdate(acp.UpdateToolCallMore, "a", acp.ToolCompleted, "")).Events)...)
	if want := `TOOL_CALL_RESULT:b= TOOL_CALL_RESULT:a=`; types(got) != want {
		t.Fatalf("the results emitted %s, want %s", types(got), want)
	}

	// A call nobody heard more of is published when its turn is over, however
	// that went.
	for _, cancelled := range []bool{false, true} {
		var tr Translator
		tr.Update(toolUpdate(acp.UpdateToolCall, "c", acp.ToolPending, `{"cmd":"three"}`))
		if got := types(tr.End(cancelled)); got != `TOOL_CALL_START:c TOOL_CALL_ARGS:c={"cmd":"three"} TOOL_CALL_END:c` {
			t.Fatalf("the turn's end (cancelled: %v) emitted %s", cancelled, got)
		}
	}

	// A call another version started with its announcement is not started
	// again.
	var old Translator
	if err := old.Restore(json.RawMessage(`{"tools":{"o":{}}}`)); err != nil {
		t.Fatal(err)
	}
	got = old.Update(toolUpdate(acp.UpdateToolCallMore, "o", acp.ToolInProgress, `{"x":1}`)).Events
	if want := `TOOL_CALL_ARGS:o={"x":1} TOOL_CALL_END:o`; types(got) != want {
		t.Fatalf("a call started before emitted %s, want %s", types(got), want)
	}
}

// TestEmptyInputIsNotFinal: a call that starts running under the empty
// object it was announced with still gets the input that follows.
func TestEmptyInputIsNotFinal(t *testing.T) {
	var tr Translator
	tr.Update(toolUpdate(acp.UpdateToolCall, "tc1", acp.ToolPending, `{}`))
	if got := tr.Update(toolUpdate(acp.UpdateToolCallMore, "tc1", acp.ToolInProgress, `{}`)).Events; len(got) != 0 {
		t.Fatalf("an empty input was settled on: %s", types(got))
	}
	got := tr.Update(toolUpdate(acp.UpdateToolCallMore, "tc1", acp.ToolInProgress, `{"path":"a"}`)).Events
	if want := `TOOL_CALL_START:tc1 TOOL_CALL_ARGS:tc1={"path":"a"} TOOL_CALL_END:tc1`; types(got) != want {
		t.Fatalf("the input emitted %s, want %s", types(got), want)
	}
	// A call that never gets one ends with the empty object.
	tr.Update(toolUpdate(acp.UpdateToolCall, "tc2", acp.ToolPending, `{}`))
	tr.Update(toolUpdate(acp.UpdateToolCallMore, "tc2", acp.ToolInProgress, ""))
	got = tr.Update(toolUpdate(acp.UpdateToolCallMore, "tc2", acp.ToolCompleted, "")).Events
	if want := `TOOL_CALL_START:tc2 TOOL_CALL_ARGS:tc2={} TOOL_CALL_END:tc2 TOOL_CALL_RESULT:tc2=`; types(got) != want {
		t.Fatalf("the call's end emitted %s, want %s", types(got), want)
	}
}

// TestToolOutputNotesWhatIsNotText: output AG-UI cannot carry leaves a note
// rather than nothing.
func TestToolOutputNotesWhatIsNotText(t *testing.T) {
	var tr Translator
	tr.Update(toolUpdate(acp.UpdateToolCall, "tc1", acp.ToolPending, `{"a":1}`))
	done := toolUpdate(acp.UpdateToolCallMore, "tc1", acp.ToolCompleted, "")
	done.Content = json.RawMessage(`[
		{"type":"content","content":{"type":"text","text":"done"}},
		{"type":"content","content":{"type":"image","data":"AAAA","mimeType":"image/png"}},
		{"type":"content","content":{"type":"resource","resource":{"uri":"file:///a.bin","blob":"AAAA"}}},
		{"type":"diff","path":"/w/a.go","newText":"x"},
		{"type":"terminal","terminalId":"term-1"},
		{"type":"session","sessionId":"child-1"}]`)
	got := tr.Update(done).Events
	last := got[len(got)-1]
	text, _ := agui.TextOf(last.Content)
	want := "done\n[image image/png]\n[resource file:///a.bin]\nEdited /w/a.go\n[terminal term-1]\n[session child-1]"
	if last.Type != agui.EventTypeToolCallResult || text != want {
		t.Fatalf("the result is %q, want %q", text, want)
	}
}

// TestMeter: the running totals of a session become what each turn used.
func TestMeter(t *testing.T) {
	total := func(model string, in, out int64) agui.TokenUsage {
		return agui.TokenUsage{Model: model, InputTokens: agui.Ptr(in), OutputTokens: agui.Ptr(out), TotalTokens: agui.Ptr(in + out)}
	}
	show := func(u []agui.TokenUsage) string {
		var out []string
		for _, e := range u {
			out = append(out, fmt.Sprintf("%s:%d+%d=%d", e.Model, *e.InputTokens, *e.OutputTokens, *e.TotalTokens))
		}
		return strings.Join(out, " ")
	}
	var m Meter
	m.Begin()
	if got := show(m.Report([]agui.TokenUsage{total("a", 10, 5)})); got != "a:10+5=15" {
		t.Fatalf("the first turn used %s", got)
	}
	if got := show(m.Report([]agui.TokenUsage{total("a", 30, 10)})); got != "a:30+10=40" {
		t.Fatalf("the first turn then used %s", got)
	}
	// The next turn is charged what it adds, per model, and what another
	// replica's meter restored from this one's state would charge.
	m.Begin()
	raw, _ := json.Marshal(m)
	var other Meter
	if err := json.Unmarshal(raw, &other); err != nil {
		t.Fatal(err)
	}
	for _, m := range []*Meter{&m, &other} {
		if got := show(m.Report([]agui.TokenUsage{total("a", 50, 15), total("b", 7, 3)})); got != "a:20+5=25 b:7+3=10" {
			t.Fatalf("the second turn used %s", got)
		}
	}
	// A total that drops is a harness counting anew: nothing is lost of
	// what the turn used before, and nothing is counted twice.
	if got := show(m.Report([]agui.TokenUsage{total("a", 4, 1)})); got != "a:24+6=30 b:7+3=10" {
		t.Fatalf("after the harness began again the second turn used %s", got)
	}
	// A total reported between turns is where the next one starts.
	m.Report([]agui.TokenUsage{total("a", 9, 1), total("b", 7, 3)})
	m.Begin()
	if got := show(m.Report([]agui.TokenUsage{total("a", 10, 2), total("b", 7, 3)})); got != "a:1+1=2 b:0+0=0" {
		t.Fatalf("the third turn used %s", got)
	}
}

// TestPromptNeedsMimeType: an image or audio part without the type ACP
// requires is refused, not sent without it.
func TestPromptNeedsMimeType(t *testing.T) {
	var caps acp.AgentCapabilities
	caps.PromptCapabilities.Image, caps.PromptCapabilities.Audio = true, true
	for _, typ := range []string{"image", "audio"} {
		content := json.RawMessage(fmt.Sprintf(`[{"type":%q,"data":"AAAA"}]`, typ))
		_, err := Prompt([]agui.Message{{ID: "m1", Role: "user", Content: content}}, caps)
		if err == nil || !strings.Contains(err.Error(), "mimeType") {
			t.Errorf("%s without a mimeType: %v", typ, err)
		}
	}
	content := json.RawMessage(`[{"type":"image","data":"AAAA","mimeType":"image/png"}]`)
	blocks, err := Prompt([]agui.Message{{ID: "m1", Role: "user", Content: content}}, caps)
	if err != nil || len(blocks) != 1 || blocks[0].MimeType != "image/png" {
		t.Fatalf("an image with its type: %+v, %v", blocks, err)
	}
}
