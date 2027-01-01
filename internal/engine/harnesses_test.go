package engine

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/harness"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/memory"
	"github.com/b0bby31/tars/pkg/api"
)

func testHarnessEngine(t *testing.T, profiles Profiles, defaultHarness string) (*Engine, store.Store) {
	t.Helper()
	st := memory.New()
	t.Cleanup(st.Close)
	e := New(st, profiles, &stubRuntime{}, Config{
		Capabilities:   Capabilities{Harnesses: true, SessionTrees: true},
		DefaultHarness: defaultHarness,
	})
	return e, st
}

type stubRuntime struct{}

func (stubRuntime) Provision(context.Context, *store.Session) error { return nil }
func (stubRuntime) Release(context.Context, string) error           { return nil }

func submitJSON(t *testing.T, e *Engine, body string) (*Submission, error) {
	t.Helper()
	req, err := ParseRequest([]byte(body))
	if err != nil {
		return nil, err
	}
	return e.Submit(context.Background(), "", "", req)
}

func TestHarnessAndModelValidation(t *testing.T) {
	ctx := context.Background()
	limits := api.ProfileLimits{DefaultRunTimeoutSeconds: 60, MaxRunTimeoutSeconds: 600, DefaultIdleTTLSeconds: 60, MaxIdleTTLSeconds: 600, MaxLifetimeSeconds: 3600}
	profiles := StaticProfiles{
		{
			Name: "default", Runnable: true, Limits: limits,
			Defaults:      &api.ProfileDefaults{Harness: harness.NameClaude, Model: "claude-sonnet-4"},
			Orchestration: api.ProfileOrchestration{AllowedChildProfiles: []string{}},
		},
		{
			Name: "agy-only", Runnable: true, Limits: limits,
			AllowedHarnesses: []string{harness.NameAgy},
			Orchestration:    api.ProfileOrchestration{AllowedChildProfiles: []string{}},
		},
	}
	e, st := testHarnessEngine(t, profiles, "")

	// No authenticated harness -> 422 HARNESS_NOT_AUTHENTICATED.
	_, err := submitJSON(t, e, `{"threadId":"s1","runId":"r1","messages":[{"id":"m1","role":"user","content":"hi"}]}`)
	var ee *Error
	if !errors.As(err, &ee) || ee.Status != http.StatusUnprocessableEntity || ee.Code != api.CodeHarnessNotAuthenticated {
		t.Fatalf("expected 422 HARNESS_NOT_AUTHENTICATED, got %v", err)
	}

	// Authenticate both harnesses with distinct models.
	now := time.Now().UTC()
	if err := st.PutHarness(ctx, &store.HarnessRecord{
		Harness:           harness.NameClaude,
		Status:            api.HarnessAuthStatusAuthenticated,
		DefaultModel:      "claude-opus-4",
		Models:            []api.HarnessModel{{ModelID: "claude-opus-4", Name: "Opus 4"}, {ModelID: "claude-sonnet-4", Name: "Sonnet 4"}},
		ModelsRefreshedAt: &now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.PutHarness(ctx, &store.HarnessRecord{
		Harness:           harness.NameAgy,
		Status:            api.HarnessAuthStatusAuthenticated,
		DefaultModel:      "gemini-2.5-pro",
		Models:            []api.HarnessModel{{ModelID: "gemini-2.5-pro", Name: "Gemini 2.5 Pro"}},
		ModelsRefreshedAt: &now,
	}); err != nil {
		t.Fatal(err)
	}

	// Default resolution picks profile defaults (claude / claude-sonnet-4).
	sub, err := submitJSON(t, e, `{"threadId":"s-def","runId":"r1","messages":[{"id":"m1","role":"user","content":"hi"}]}`)
	if err != nil {
		t.Fatalf("default submit: %v", err)
	}
	if sub.Session.Harness != harness.NameClaude || sub.Session.Model != "claude-sonnet-4" {
		t.Fatalf("got harness=%q model=%q", sub.Session.Harness, sub.Session.Model)
	}

	// Switching harness ignores profile default model from the other harness and uses agy's defaultModel.
	sub, err = submitJSON(t, e, `{"threadId":"s-agy","runId":"r1","messages":[{"id":"m1","role":"user","content":"hi"}],"forwardedProps":{"session":{"harness":"agy"}}}`)
	if err != nil {
		t.Fatalf("agy submit: %v", err)
	}
	if sub.Session.Harness != harness.NameAgy || sub.Session.Model != "gemini-2.5-pro" {
		t.Fatalf("got harness=%q model=%q", sub.Session.Harness, sub.Session.Model)
	}

	// Unknown harness -> 422 INVALID_INPUT.
	_, err = submitJSON(t, e, `{"threadId":"s-bad-h","runId":"r1","messages":[{"id":"m1","role":"user","content":"hi"}],"forwardedProps":{"session":{"harness":"nope"}}}`)
	if !errors.As(err, &ee) || ee.Status != http.StatusUnprocessableEntity || ee.Code != api.CodeInvalidInput {
		t.Fatalf("expected 422 INVALID_INPUT for unknown harness, got %v", err)
	}

	// Disallowed harness for profile -> 422 INVALID_INPUT.
	_, err = submitJSON(t, e, `{"threadId":"s-disallowed","runId":"r1","messages":[{"id":"m1","role":"user","content":"hi"}],"forwardedProps":{"session":{"profile":"agy-only","harness":"claude"}}}`)
	if !errors.As(err, &ee) || ee.Status != http.StatusUnprocessableEntity || ee.Code != api.CodeInvalidInput {
		t.Fatalf("expected 422 INVALID_INPUT for disallowed harness, got %v", err)
	}

	// Unknown model for harness -> 422 INVALID_INPUT.
	_, err = submitJSON(t, e, `{"threadId":"s-bad-m","runId":"r1","messages":[{"id":"m1","role":"user","content":"hi"}],"forwardedProps":{"session":{"harness":"agy","model":"claude-opus-4"}}}`)
	if !errors.As(err, &ee) || ee.Status != http.StatusUnprocessableEntity || ee.Code != api.CodeInvalidInput {
		t.Fatalf("expected 422 INVALID_INPUT for unknown model, got %v", err)
	}
}

func TestSpawnInheritsAndOverridesHarnessAndModel(t *testing.T) {
	ctx := context.Background()
	limits := api.ProfileLimits{DefaultRunTimeoutSeconds: 60, MaxRunTimeoutSeconds: 600, DefaultIdleTTLSeconds: 60, MaxIdleTTLSeconds: 600, MaxLifetimeSeconds: 3600}
	profiles := StaticProfiles{
		{Name: "lead", Runnable: true, Limits: limits, Orchestration: api.ProfileOrchestration{AllowSpawn: true, AllowedChildProfiles: []string{"worker"}}},
		{Name: "worker", Runnable: true, Limits: limits, Orchestration: api.ProfileOrchestration{AllowedChildProfiles: []string{}}},
	}
	e, st := testHarnessEngine(t, profiles, "")
	now := time.Now().UTC()
	_ = st.PutHarness(ctx, &store.HarnessRecord{
		Harness: harness.NameClaude, Status: api.HarnessAuthStatusAuthenticated, DefaultModel: "claude-opus-4",
		Models:            []api.HarnessModel{{ModelID: "claude-opus-4"}, {ModelID: "claude-sonnet-4"}},
		ModelsRefreshedAt: &now,
	})
	_ = st.PutHarness(ctx, &store.HarnessRecord{
		Harness: harness.NameAgy, Status: api.HarnessAuthStatusAuthenticated, DefaultModel: "gemini-2.5-pro",
		Models:            []api.HarnessModel{{ModelID: "gemini-2.5-pro"}},
		ModelsRefreshedAt: &now,
	})

	parent, err := submitJSON(t, e, `{"threadId":"lead-1","runId":"r1","messages":[{"id":"m1","role":"user","content":"go"}],"forwardedProps":{"session":{"profile":"lead","harness":"claude","model":"claude-sonnet-4"}}}`)
	if err != nil {
		t.Fatal(err)
	}
	caller := Caller{SessionID: parent.Session.ID, Orchestration: profiles[0].Orchestration}

	// Inherits parent harness and model when omitted.
	child1, err := e.Spawn(ctx, caller, SpawnRequest{Profile: "worker", Prompt: "task 1"})
	if err != nil {
		t.Fatalf("Spawn inherit: %v", err)
	}
	if child1.Session.Harness != harness.NameClaude || child1.Session.Model != "claude-sonnet-4" {
		t.Fatalf("child1 got harness=%q model=%q", child1.Session.Harness, child1.Session.Model)
	}

	// Overriding harness without model uses the new harness's default model (does not inherit parent's model).
	child2, err := e.Spawn(ctx, caller, SpawnRequest{Profile: "worker", Prompt: "task 2", Harness: harness.NameAgy})
	if err != nil {
		t.Fatalf("Spawn override harness: %v", err)
	}
	if child2.Session.Harness != harness.NameAgy || child2.Session.Model != "gemini-2.5-pro" {
		t.Fatalf("child2 got harness=%q model=%q", child2.Session.Harness, child2.Session.Model)
	}

	// Overriding model while keeping parent's harness.
	child3, err := e.Spawn(ctx, caller, SpawnRequest{Profile: "worker", Prompt: "task 3", Model: "claude-opus-4"})
	if err != nil {
		t.Fatalf("Spawn override model: %v", err)
	}
	if child3.Session.Harness != harness.NameClaude || child3.Session.Model != "claude-opus-4" {
		t.Fatalf("child3 got harness=%q model=%q", child3.Session.Harness, child3.Session.Model)
	}
}
