package engine_test

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/pkg/api"
)

// TestParseRequestHoldsMessagesToTheSchema checks the members AG-UI 1.0
// defines against docs/api/ag-ui/1.0/schema.json.
func TestParseRequestHoldsMessagesToTheSchema(t *testing.T) {
	input := func(rest string) string {
		return `{"threadId":"t","runId":"r","messages":[{"id":"u","role":"user","content":"hi"}]` + rest + `}`
	}
	messages := func(list string) string { return `{"threadId":"t","runId":"r","messages":[` + list + `]}` }
	valid := map[string]string{
		"state of any kind":                   input(`,"state":[1,"two"],"tools":[],"context":[]`),
		"unknown members":                     input(`,"somethingNew":{"a":null},"state":{}`),
		"a tool result in parts":              messages(`{"id":"t1","role":"tool","toolCallId":"c","content":[{"type":"text","text":"out"},{"type":"image","source":{"type":"url","value":"https://example.com/a.png"}}]}`),
		"a tool result as text":               messages(`{"id":"t1","role":"tool","toolCallId":"c","content":"out"}`),
		"a user message in parts":             messages(`{"id":"u","role":"user","content":[{"type":"text","text":"hi"}]}`),
		"an assistant that only called tools": messages(`{"id":"a","role":"assistant","toolCalls":[]},{"id":"u","role":"user","content":"hi"}`),
		"reasoning with text":                 messages(`{"id":"r","role":"reasoning","content":""},{"id":"u","role":"user","content":"hi"}`),
		"an activity":                         messages(`{"id":"a","role":"activity","activityType":"plan","content":{"steps":[]}},{"id":"u","role":"user","content":"hi"}`),
	}
	for name, body := range valid {
		if _, err := engine.ParseRequest([]byte(body)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	malformed := map[string]string{
		"state null":                     input(`,"state":null`),
		"tools null":                     input(`,"tools":null`),
		"context null":                   input(`,"context":null`),
		"resume null":                    input(`,"resume":null`),
		"reasoning without content":      messages(`{"id":"r","role":"reasoning"}`),
		"reasoning in parts":             messages(`{"id":"r","role":"reasoning","content":[{"type":"text","text":"x"}]}`),
		"activity without a type":        messages(`{"id":"a","role":"activity","content":{}}`),
		"activity without content":       messages(`{"id":"a","role":"activity","activityType":"plan"}`),
		"activity with text content":     messages(`{"id":"a","role":"activity","activityType":"plan","content":"x"}`),
		"a number among a user's parts":  messages(`{"id":"u","role":"user","content":[123]}`),
		"a part without a type":          messages(`{"id":"u","role":"user","content":[{"text":"x"}]}`),
		"a string among a tool's parts":  messages(`{"id":"t1","role":"tool","toolCallId":"c","content":["out"]}`),
		"an assistant message in parts":  messages(`{"id":"a","role":"assistant","content":[{"type":"text","text":"x"}]}`),
		"a tool result that is a number": messages(`{"id":"t1","role":"tool","toolCallId":"c","content":3}`),
	}
	part := func(p string) string { return messages(`{"id":"u","role":"user","content":[` + p + `]}`) }
	for name, p := range map[string]string{
		"a part with a numeric type":            `{"type":1}`,
		"a text part without text":              `{"type":"text"}`,
		"a text part with a numeric text":       `{"type":"text","text":5}`,
		"a text part with a null text":          `{"type":"text","text":null}`,
		"a part with a numeric id":              `{"type":"text","text":"x","id":7}`,
		"a part with null metadata":             `{"type":"text","text":"x","metadata":null}`,
		"an image without a source":             `{"type":"image"}`,
		"an image with a null source":           `{"type":"image","source":null}`,
		"an image with a string source":         `{"type":"image","source":"https://example.com/a.png"}`,
		"a source without a type":               `{"type":"audio","source":{"value":"x"}}`,
		"a source with a numeric type":          `{"type":"audio","source":{"type":3,"value":"x"}}`,
		"a source without a value":              `{"type":"video","source":{"type":"url"}}`,
		"a source with a numeric value":         `{"type":"video","source":{"type":"url","value":1}}`,
		"inline data without a media type":      `{"type":"document","source":{"type":"data","value":"AAAA"}}`,
		"a source with a numeric media type":    `{"type":"document","source":{"type":"url","value":"u","mimeType":1}}`,
		"a file source with a numeric provider": `{"type":"image","source":{"type":"file","value":"f","provider":1}}`,
	} {
		malformed[name] = part(p)
	}
	for name, body := range malformed {
		_, err := engine.ParseRequest([]byte(body))
		if err == nil {
			t.Errorf("%s was accepted", name)
			continue
		}
		wantCode(t, err, http.StatusUnprocessableEntity, api.CodeInvalidInput)
	}
	// An activity message is checked and then left out of the conversation.
	req, err := engine.ParseRequest([]byte(valid["an activity"]))
	if err != nil || len(req.Input.Messages) != 1 || req.Input.Messages[0].ID != "u" {
		t.Fatalf("activity message kept: %+v %v", req, err)
	}
	// What is unknown does not survive.
	req, _ = engine.ParseRequest([]byte(valid["unknown members"]))
	if raw, _ := req.Input.MarshalJSON(); strings.Contains(string(raw), "somethingNew") {
		t.Fatalf("an unknown member was kept: %s", raw)
	}
}

// TestParseRequestNormalizesContentParts: of a content part only what
// AG-UI 1.0 defines for its variant is kept, and a part of a variant it
// does not define is left out, as any member that is not recognized is.
func TestParseRequestNormalizesContentParts(t *testing.T) {
	body := `{"threadId":"t","runId":"r","messages":[{"id":"u","role":"user","content":[
		{"type":"text","text":"a <b>","extra":1,"source":{"type":"url","value":"x"}},
		{"type":"text","text":"","id":"p2","metadata":{"k": null}},
		{"type":"hologram","depth":3},
		{"type":"image","text":"no","source":{"type":"data","value":"AAAA","mimeType":"image/png","provider":"x","more":true}},
		{"type":"audio","source":{"type":"url","value":"https://example.com/a.mp3","provider":"x"},"metadata":[1, 2]},
		{"type":"video","source":{"type":"file","value":"file_1","provider":"openai","mimeType":"video/mp4","size":9}},
		{"type":"document","source":{"type":"carrier-pigeon","value":"coo"}}
	]}]}`
	req, err := engine.ParseRequest([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	var got, want any
	wantJSON := `[
		{"type":"text","text":"a <b>"},
		{"type":"text","id":"p2","text":"","metadata":{"k":null}},
		{"type":"image","source":{"type":"data","value":"AAAA","mimeType":"image/png"}},
		{"type":"audio","source":{"type":"url","value":"https://example.com/a.mp3"},"metadata":[1,2]},
		{"type":"video","source":{"type":"file","value":"file_1","provider":"openai","mimeType":"video/mp4"}}
	]`
	if err := json.Unmarshal(req.Input.Messages[0].Content, &got); err != nil {
		t.Fatalf("content %s: %v", req.Input.Messages[0].Content, err)
	}
	_ = json.Unmarshal([]byte(wantJSON), &want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("content is %s\nwant %s", req.Input.Messages[0].Content, wantJSON)
	}
}
