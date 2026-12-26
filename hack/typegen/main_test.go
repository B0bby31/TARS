package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// The committed types must be what the generator produces from docs/api.
func TestGeneratedTypesAreCurrent(t *testing.T) {
	root := filepath.Join("..", "..")
	files, err := Generate(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 {
		t.Fatalf("expected two generated files, got %d", len(files))
	}
	for path, want := range files {
		got, err := os.ReadFile(filepath.Join(root, path))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s is stale: run `make generate`", path)
		}
	}
}

func marshal(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// A union value writes a nullable field only for the variant that has it.
func TestUnionNullableFieldStaysWithItsVariant(t *testing.T) {
	run := marshal(t, api.FleetEvent{Seq: 1, Type: "run.updated", SessionID: "s", RunID: "r", Status: "running"})
	if strings.Contains(run, "activeRunId") {
		t.Errorf("run.updated carries activeRunId: %s", run)
	}
	session := marshal(t, api.FleetEvent{Seq: 1, Type: "session.updated", SessionID: "s", Status: "idle"})
	if !strings.Contains(session, `"activeRunId":null`) || !json.Valid([]byte(session)) {
		t.Errorf("session.updated should write activeRunId as null: %s", session)
	}
	id := "r"
	session = marshal(t, api.FleetEvent{Seq: 1, Type: "session.updated", SessionID: "s", Status: "running", ActiveRunID: &id})
	if strings.Count(session, "activeRunId") != 1 || !strings.Contains(session, `"activeRunId":"r"`) {
		t.Errorf("session.updated should write activeRunId once: %s", session)
	}
}

// A union value keeps the empty lists its variant requires.
func TestUnionKeepsRequiredEmptyLists(t *testing.T) {
	var ev agui.Event
	if err := json.Unmarshal([]byte(`{"type":"MESSAGES_SNAPSHOT","messages":[]}`), &ev); err != nil {
		t.Fatal(err)
	}
	if got := marshal(t, ev); got != `{"type":"MESSAGES_SNAPSHOT","messages":[]}` {
		t.Errorf("round trip = %s", got)
	}
	if got := marshal(t, agui.Event{Type: agui.EventTypeMessagesSnapshot}); got != `{"type":"MESSAGES_SNAPSHOT","messages":[]}` {
		t.Errorf("nil messages = %s", got)
	}
	if got := marshal(t, agui.Event{Type: agui.EventTypeActivityDelta}); !strings.Contains(got, `"patch":[]`) {
		t.Errorf("nil patch = %s", got)
	}
	// Other variants do not grow the field.
	if got := marshal(t, agui.Event{Type: agui.EventTypeRunStarted, ThreadID: "t", RunID: "r"}); strings.Contains(got, "messages") || strings.Contains(got, "patch") {
		t.Errorf("RUN_STARTED = %s", got)
	}
}

func TestRequiredMapsAndBooleanConstants(t *testing.T) {
	if got := marshal(t, agui.ActivitySnapshotEvent{MessageID: "m", ActivityType: "a"}); !strings.Contains(got, `"content":{}`) {
		t.Errorf("nil required map = %s", got)
	}
	if got := marshal(t, api.LiveView{Interactive: true}); !strings.Contains(got, `"interactive":false`) {
		t.Errorf("interactive is the constant false: %s", got)
	}
	if got := marshal(t, api.CapabilitiesResponseCapabilities{HistoryEditing: true}); !strings.Contains(got, `"historyEditing":false`) {
		t.Errorf("historyEditing is the constant false: %s", got)
	}
}

// Lists, maps and referenced enums that admit null are not forced to [] or {}.
func TestNullableListsMapsAndEnumReferences(t *testing.T) {
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(`
Colour: { type: [string, "null"], enum: [red, green] }
Names: { type: [array, "null"], items: { type: string } }
Thing:
  type: object
  required: [tags, labels, names, colour, plain]
  properties:
    tags: { type: [array, "null"], items: { type: string } }
    labels: { type: [object, "null"] }
    names: { $ref: "#/defs/Names" }
    colour: { $ref: "#/defs/Colour" }
    plain: { type: array, items: { type: string } }
    maybe: { type: [array, "null"], items: { type: string } }
`), &doc); err != nil {
		t.Fatal(err)
	}
	g := &generator{pkg: "x", defs: fromYAML(doc.Content[0]), local: "#/defs/"}
	out, err := g.generate()
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	src := strings.Join(strings.Fields(string(out)), " ")
	for _, want := range []string{
		"Tags []string `json:\"tags\"`",
		"Labels map[string]any `json:\"labels\"`",
		"Names Names `json:\"names\"`",
		"Colour *Colour `json:\"colour\"`",
		"Maybe []string `json:\"maybe\"`",
		"if p.Plain == nil { p.Plain = []string{} }",
	} {
		if !strings.Contains(src, want) {
			t.Errorf("generated source lacks %q:\n%s", want, out)
		}
	}
	for _, unwanted := range []string{"p.Tags == nil", "p.Labels == nil", "p.Names == nil"} {
		if strings.Contains(src, unwanted) {
			t.Errorf("a nullable field is forced non-null (%s):\n%s", unwanted, out)
		}
	}
}

// A union value writes the fields its variant declares and no other
// variant's: an empty list that one variant requires is not another's.
func TestUnionOmitsFieldsOfOtherVariants(t *testing.T) {
	if got := marshal(t, agui.RunFinishedOutcome{Type: "success", Interrupts: []agui.Interrupt{}}); got != `{"type":"success"}` {
		t.Errorf("success with another variant's empty list = %s", got)
	}
	if got := marshal(t, agui.RunFinishedOutcome{Type: "interrupt", Interrupts: []agui.Interrupt{}, PendingToolCallIds: []string{"c"}}); got != `{"type":"interrupt","interrupts":[]}` {
		t.Errorf("interrupt = %s", got)
	}
	if got := marshal(t, agui.RunFinishedOutcome{Type: "success", PendingToolCallIds: []string{"c"}}); got != `{"type":"success","pendingToolCallIds":["c"]}` {
		t.Errorf("success keeps its own list: %s", got)
	}
	if got := marshal(t, agui.Event{Type: agui.EventTypeRunStarted, ThreadID: "t", RunID: "r", Messages: []agui.Message{}, Patch: []agui.JsonPatchOperation{}}); got != `{"type":"RUN_STARTED","threadId":"t","runId":"r"}` {
		t.Errorf("RUN_STARTED with other variants' empty lists = %s", got)
	}
	// Scalars and objects of other variants stay behind as well.
	if got := marshal(t, agui.Event{Type: agui.EventTypeTextMessageEnd, MessageID: "m", Delta: json.RawMessage(`"x"`), ToolCallID: "c", StepName: "s"}); got != `{"type":"TEXT_MESSAGE_END","messageId":"m"}` {
		t.Errorf("TEXT_MESSAGE_END with other variants' fields = %s", got)
	}
	if got := marshal(t, agui.JsonPatchOperation{Op: "remove", Path: "/a", From: "/b", Value: json.RawMessage(`1`)}); got != `{"op":"remove","path":"/a"}` {
		t.Errorf("remove = %s", got)
	}
	if got := marshal(t, api.FleetEvent{Seq: 1, Type: "run.updated", SessionID: "s", RunID: "r", Status: "running", ArtifactID: "a", Name: "n"}); strings.Contains(got, "artifactId") || strings.Contains(got, "name") {
		t.Errorf("run.updated with an artifact's fields = %s", got)
	}
	// A discriminator that names no variant has nothing to select by.
	if got := marshal(t, agui.RunFinishedOutcome{Type: "later", PendingToolCallIds: []string{"c"}}); got != `{"type":"later","pendingToolCallIds":["c"]}` {
		t.Errorf("an unknown variant = %s", got)
	}
}
