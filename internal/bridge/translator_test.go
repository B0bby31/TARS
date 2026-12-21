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
				if out.Usage != nil {
					usage, _ := json.Marshal(map[string]any{"usage": out.Usage})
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
