package apischema

import (
	"net/http"
	"strings"
	"testing"
)

func load(t *testing.T) *Contract {
	t.Helper()
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestEveryComponentCompiles(t *testing.T) {
	c := load(t)
	schemas := c.lookup("#/components/schemas")
	if len(schemas) < 30 {
		t.Fatalf("expected the component schemas, got %d", len(schemas))
	}
	for name := range schemas {
		if _, err := c.schema(openAPIURL + "#/components/schemas/" + name); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestValidateComponent(t *testing.T) {
	c := load(t)
	good := `{"error":{"code":"NOT_FOUND","message":"no such session"}}`
	if err := c.ValidateComponent("ErrorEnvelope", []byte(good)); err != nil {
		t.Fatal(err)
	}
	if err := c.ValidateComponent("ErrorEnvelope", []byte(`{"error":{"code":"NOT_FOUND"}}`)); err == nil {
		t.Fatal("an envelope without a message must fail")
	}
	if err := c.ValidateComponent("CapabilitiesResponse", []byte(`{"apiVersion":"1","backend":"x","version":"1","eventProtocol":"ag-ui/1.0","capabilities":{"sessions":true,"sessionTrees":false,"hibernation":false,"interrupts":false,"workspaces":false,"artifacts":false,"harnesses":false,"historyEditing":true,"liveViews":[]}}`)); err == nil {
		t.Fatal("historyEditing: true must fail")
	}
}

func TestValidateAGUI(t *testing.T) {
	c := load(t)
	if err := c.ValidateAGUI("Event", []byte(`{"type":"TEXT_MESSAGE_CONTENT","messageId":"m1","delta":"hi"}`)); err != nil {
		t.Fatal(err)
	}
	// AG-UI objects are closed.
	if err := c.ValidateAGUI("Event", []byte(`{"type":"TEXT_MESSAGE_CONTENT","messageId":"m1","delta":"hi","extra":1}`)); err == nil {
		t.Fatal("an unknown member must fail")
	}
	if err := c.ValidateAGUI("Event", []byte(`{"type":"RUN_FINISHED","threadId":"t","runId":"r","outcome":{"type":"cancelled"}}`)); err != nil {
		t.Fatal(err)
	}
}

func TestMatchAndValidateResponse(t *testing.T) {
	c := load(t)
	op, ok := c.Match("GET", "/v1/sessions/abc/runs/r1?x=1")
	if !ok || op.ID != "getRun" {
		t.Fatalf("got %+v, %v", op, ok)
	}
	if _, ok := c.Match("DELETE", "/v1/sessions/abc"); ok {
		t.Fatal("DELETE is not documented")
	}
	body := `{"error":{"code":"NOT_FOUND","message":"x"}}`
	if err := op.ValidateResponse(404, "application/json; charset=utf-8", []byte(body)); err != nil {
		t.Fatal(err)
	}
	err := op.ValidateResponse(418, "application/json", []byte(body))
	if err == nil || !strings.Contains(err.Error(), "not documented") {
		t.Fatalf("undocumented status: %v", err)
	}
	if err := op.ValidateResponse(200, "application/json", []byte(`{"runId":"r1"}`)); err == nil {
		t.Fatal("an incomplete Run must fail")
	}
}

func TestValidateHeaders(t *testing.T) {
	c := load(t)
	events, ok := c.Match("POST", "/v1/sessions/abc/events")
	if !ok {
		events, ok = c.Match("GET", "/v1/sessions/abc/events")
	}
	if !ok {
		t.Fatal("the session event stream is not documented")
	}
	good := http.Header{"Cache-Control": {"no-cache"}, "X-Accel-Buffering": {"no"}}
	if err := events.ValidateHeaders(200, good); err != nil {
		t.Fatal(err)
	}
	bad := http.Header{"Cache-Control": {"max-age=60"}, "X-Accel-Buffering": {"no"}}
	if err := events.ValidateHeaders(200, bad); err == nil || !strings.Contains(err.Error(), "Cache-Control") {
		t.Fatalf("a cacheable stream must fail: %v", err)
	}
	// Neither header is marked required, so leaving one out is allowed.
	if err := events.ValidateHeaders(200, http.Header{}); err != nil {
		t.Fatal(err)
	}

	download, ok := c.Match("GET", "/v1/sessions/abc/artifacts/a1")
	if !ok {
		t.Fatal("the artifact download is not documented")
	}
	if err := download.ValidateHeaders(302, http.Header{}); err == nil || !strings.Contains(err.Error(), "Location") {
		t.Fatalf("a redirect without Location must fail: %v", err)
	}
	if err := download.ValidateHeaders(302, http.Header{"Location": {"https://blobs.example/a1?sig=x"}}); err != nil {
		t.Fatal(err)
	}
}

// A literal path segment wins over a parameter, whatever order the document's
// paths come in.
func TestMatchPrefersLiteralSegments(t *testing.T) {
	op := func(id string) map[string]any {
		return map[string]any{"get": map[string]any{"operationId": id}}
	}
	c := &Contract{openapi: map[string]any{"paths": map[string]any{
		"/things/{thingId}":        op("getThing"),
		"/things/search":           op("searchThings"),
		"/things/{thingId}/parts":  op("listParts"),
		"/things/search/{queryId}": op("getQuery"),
		"/{kind}/search":           op("searchKind"),
	}}}
	for path, want := range map[string]string{
		"/things/search":       "searchThings",
		"/things/t1":           "getThing",
		"/things/search/parts": "getQuery",
		"/things/t1/parts":     "listParts",
		"/widgets/search":      "searchKind",
	} {
		for range 20 { // map order varies between calls
			got, ok := c.Match("GET", path)
			if !ok || got.ID != want {
				t.Fatalf("%s: got %q, %v; want %q", path, got.ID, ok, want)
			}
		}
	}
}
