package api_test

import (
	"encoding/json"
	"testing"

	"github.com/b0bby31/tars/internal/apischema"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// Zero-ish values of every response type must satisfy the contract, so that a
// handler cannot emit null for a required list or drop a constant.
func TestGeneratedTypesValidate(t *testing.T) {
	c, err := apischema.Load("")
	if err != nil {
		t.Fatal(err)
	}
	now := "2026-12-17T00:10:00Z"
	session := api.Session{
		SessionID: "s1", Profile: "default", Harness: "claude", Status: api.SessionStatusQueued, CreatedAt: now,
		Lifecycle: api.Lifecycle{RunTimeoutSeconds: 1, MaxLifetimeSeconds: 1, OnIdle: api.OnIdleClose},
	}
	run := api.Run{RunID: "r1", SessionID: "s1", Status: api.RunStatusQueued, CreatedAt: now}
	cases := map[string]any{
		"ErrorEnvelope":        api.ErrorEnvelope{Error: api.ErrorEnvelopeError{Code: api.CodeNotFound, Message: "x"}},
		"CapabilitiesResponse": api.CapabilitiesResponse{Backend: "tars", Version: "dev"},
		"ProfileList":          api.ProfileList{},
		"Profile": api.Profile{Name: "default", Limits: api.ProfileLimits{
			DefaultRunTimeoutSeconds: 1, MaxRunTimeoutSeconds: 1, MaxLifetimeSeconds: 1}},
		"WorkspaceList":               api.WorkspaceList{},
		"Harness":                     api.Harness{Harness: "claude", Status: api.HarnessAuthStatusUnauthenticated},
		"HarnessList":                 api.HarnessList{},
		"HarnessLoginRequest":         api.HarnessLoginRequest{Method: api.HarnessAuthMethodApiKey},
		"HarnessLoginResponse":        api.HarnessLoginResponse{Status: api.HarnessLoginStatusPending},
		"HarnessLoginCompleteRequest": api.HarnessLoginCompleteRequest{},
		"Session":                     session,
		"SessionList":          api.SessionList{Items: []api.Session{session}},
		"SessionTreeNode":      api.SessionTreeNode{Session: session},
		"Run":                  run,
		"RunList":              api.RunList{},
		"SessionAndRun":        api.SessionAndRun{Session: session, Run: run},
		"MessagesSnapshot":     api.MessagesSnapshot{SessionID: "s1"},
		"PendingInterruptList": api.PendingInterruptList{},
		"PendingInterrupt":     api.PendingInterrupt{SessionID: "s1", RunID: "r1", Interrupt: agui.Interrupt{ID: "i", Reason: "tool_approval"}},
		"LiveViewList":         api.LiveViewList{},
		"ArtifactList":         api.ArtifactList{},
		"SessionUpdatedEvent":  api.SessionUpdatedEvent{Seq: 1, SessionID: "s1", Timestamp: now, Status: api.SessionStatusQueued},
		"RunUpdatedEvent":      api.RunUpdatedEvent{Seq: 1, SessionID: "s1", Timestamp: now, RunID: "r1", Status: api.RunStatusRunning},
		"FleetEvent":           api.RunUpdatedEvent{Seq: 1, SessionID: "s1", Timestamp: now, RunID: "r1", Status: api.RunStatusRunning},
	}
	for name, value := range cases {
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.ValidateComponent(name, raw); err != nil {
			t.Errorf("%s\n%v", raw, err)
		}
	}
}

func TestSessionOptionsKeepsZeroAndAbsentApart(t *testing.T) {
	var opts api.SessionOptions
	if err := json.Unmarshal([]byte(`{"lifecycle":{"idleTtlSeconds":0}}`), &opts); err != nil {
		t.Fatal(err)
	}
	if opts.Lifecycle == nil || opts.Lifecycle.IdleTTLSeconds == nil || *opts.Lifecycle.IdleTTLSeconds != 0 {
		t.Fatalf("idleTtlSeconds: 0 was lost: %+v", opts.Lifecycle)
	}
	if opts.Lifecycle.RunTimeoutSeconds != nil {
		t.Fatal("an absent member must stay nil")
	}
}
