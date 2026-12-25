package engine_test

import (
	"net/http"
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
