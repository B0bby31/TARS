package kube

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/pkg/api"
)

func object(apiVersion, kind, namespace, name string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": apiVersion, "kind": kind,
		"metadata": map[string]any{"name": name, "namespace": namespace},
		"spec":     spec,
	}}
}

func TestProfiles(t *testing.T) {
	profile := func(name string, spec map[string]any) *unstructured.Unstructured {
		if spec["brain"] == nil {
			spec["brain"] = map[string]any{"harness": "claude", "image": "brain:1"}
		}
		if spec["hands"] == nil {
			spec["hands"] = map[string]any{"provider": "agent-sandbox"}
		}
		return object("tars.io/v1alpha1", "AgentProfile", "agent-orchestrator", name, spec)
	}
	pool := func(namespace, name string) *unstructured.Unstructured {
		return object("extensions.agents.x-k8s.io/v1beta1", "SandboxWarmPool", namespace, name, map[string]any{})
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{profileGVR: "AgentProfileList", poolGVR: "SandboxWarmPoolList", claimGVR: "SandboxClaimList"},
		profile("worker", map[string]any{
			"description": "Writes code.",
			"brain": map[string]any{"harness": "claude", "image": "brain:1", "sessionMeta": map[string]any{
				"claudeCode": map[string]any{"options": map[string]any{"tools": []any{"Read"}}},
			}},
			"sandbox":      map[string]any{"warmPool": "tars-worker", "liveViews": []any{"terminal_pty", "vnc"}, "hibernate": true},
			"limits":       map[string]any{"maxRunTimeoutSeconds": int64(7200), "defaultIdleTtlSeconds": int64(60)},
			"outputSchema": map[string]any{"type": "object"},
		}),
		profile("meta", map[string]any{
			"sandbox":       map[string]any{"warmPool": "tars-meta"},
			"hands":         map[string]any{"provider": "none"},
			"orchestration": map[string]any{"allowSpawn": true, "maxChildren": int64(3), "allowedChildProfiles": []any{"worker"}},
		}),
		profile("legacy", map[string]any{"hands": map[string]any{"provider": "agent-sandbox", "warmpool": "old-pool"}}),
		profile("poolless", map[string]any{"sandbox": map[string]any{"warmPool": "missing"}}),
		profile("bad-views", map[string]any{"sandbox": map[string]any{"warmPool": "tars-worker", "liveViews": []any{"hologram"}}}),
		profile("blind", map[string]any{
			"sandbox": map[string]any{"warmPool": "tars-meta", "liveViews": []any{"terminal_pty"}},
			"hands":   map[string]any{"provider": "none"},
		}),
		profile("bad-limits", map[string]any{
			"sandbox": map[string]any{"warmPool": "tars-worker"},
			"limits":  map[string]any{"defaultRunTimeoutSeconds": int64(9000)},
		}),
		profile("bad-schema", map[string]any{
			"sandbox":      map[string]any{"warmPool": "tars-worker"},
			"outputSchema": map[string]any{"type": "objekt"},
		}),
		object("tars.io/v1alpha1", "AgentProfile", "elsewhere", "foreign", map[string]any{}),
		pool("agent-sandboxes", "tars-worker"), pool("agent-sandboxes", "tars-meta"),
		pool("agent-orchestrator", "missing"), // a pool in the wrong namespace does not count
	)
	p := NewProfiles(client, "agent-orchestrator", "agent-sandboxes", 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := p.Start(ctx, 10*time.Second); err != nil {
		t.Fatal(err)
	}

	if !p.Synced() {
		t.Fatal("started but not synced")
	}
	var names []string
	for _, profile := range p.List() {
		names = append(names, profile.Name)
	}
	if strings.Join(names, ",") != "bad-limits,bad-schema,bad-views,blind,legacy,meta,poolless,worker" {
		t.Fatalf("List = %v", names)
	}
	if _, ok := p.Get("foreign"); ok {
		t.Fatal("a profile of another namespace was found")
	}

	worker, _ := p.Get("worker")
	wantLimits := api.ProfileLimits{DefaultRunTimeoutSeconds: 900, MaxRunTimeoutSeconds: 7200, DefaultIdleTTLSeconds: 60, MaxIdleTTLSeconds: 1800, MaxLifetimeSeconds: 14400}
	if !worker.Runnable || worker.Limits != wantLimits || worker.OutputSchema["type"] != "object" ||
		worker.Capabilities.Identity.Type != "claude" || worker.Description != "Writes code." {
		t.Fatalf("worker = %+v", worker)
	}
	if sb, _ := p.Sandbox("worker"); sb != (Sandbox{WarmPool: "tars-worker", Hands: true, SessionMeta: `{"claudeCode":{"options":{"tools":["Read"]}}}`}) || !p.UsesWorkspace("worker") {
		t.Fatalf("worker sandbox = %+v", sb)
	}
	if got := engine.ProfileViews(worker); len(got) != 2 || got[0] != "terminal_pty" || got[1] != "vnc" {
		t.Fatalf("worker's views = %v", got)
	}
	// As the engine reads it back from a session's snapshot.
	var snapshot api.Profile
	raw, _ := json.Marshal(worker)
	if err := json.Unmarshal(raw, &snapshot); err != nil || len(engine.ProfileViews(snapshot)) != 2 {
		t.Fatalf("worker's views after a round trip: %v, %v", engine.ProfileViews(snapshot), err)
	}
	if !engine.ProfileHibernates(worker) || !engine.ProfileHibernates(snapshot) {
		t.Fatal("worker does not hibernate")
	}
	meta, _ := p.Get("meta")
	if len(engine.ProfileViews(meta)) != 0 || meta.Capabilities.Custom != nil || engine.ProfileHibernates(meta) {
		t.Fatalf("meta's views = %v", meta.Capabilities.Custom)
	}
	if !meta.Runnable || !meta.Orchestration.AllowSpawn || meta.Orchestration.MaxChildren != 3 ||
		len(meta.Orchestration.AllowedChildProfiles) != 1 || len(meta.Warnings) != 0 || p.UsesWorkspace("meta") ||
		p.ResolvesChildInterrupts("worker") {
		t.Fatalf("meta = %+v", meta)
	}
	if bad, _ := p.Get("bad-schema"); bad.Capabilities.Output != nil {
		t.Error("a profile with a schema that does not compile offers structured output")
	}
	for name, problem := range map[string]string{
		"legacy":     "spec.sandbox.warmPool is not set",
		"poolless":   `warm pool "missing" does not exist`,
		"bad-limits": "defaultRunTimeoutSeconds is above",
		"bad-views":  `"hologram" is not a kind of view`,
		"blind":      "a profile without Hands has nothing to watch",
		"bad-schema": "spec.outputSchema is not a JSON Schema",
	} {
		got, _ := p.Get(name)
		if got.Runnable || len(got.Problems) != 1 || !strings.Contains(got.Problems[0], problem) {
			t.Errorf("%s: runnable=%v problems=%v", name, got.Runnable, got.Problems)
		}
	}
}
