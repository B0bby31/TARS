package apischema

import (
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
	if err := c.ValidateComponent("CapabilitiesResponse", []byte(`{"apiVersion":"1","backend":"x","version":"1","eventProtocol":"ag-ui/1.0","capabilities":{"sessions":true,"sessionTrees":false,"hibernation":false,"interrupts":false,"workspaces":false,"artifacts":false,"historyEditing":true,"liveViews":[]}}`)); err == nil {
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
