package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	store "github.com/b0bby31/tars/internal/taskstore"
	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
	"github.com/b0bby31/tars/pkg/contract"
)

const securityReviewerSchema = `{
  "type": "object",
  "required": ["risk_level", "approved", "findings"],
  "properties": {
    "risk_level": {"type": "string", "enum": ["low", "medium", "high", "critical"]},
    "approved": {"type": "boolean"},
    "findings": {"type": "array", "items": {
      "type": "object",
      "required": ["severity", "file", "summary"],
      "properties": {"severity": {"type": "string"}, "file": {"type": "string"}, "summary": {"type": "string"}}
    }}
  }
}`

// securityReviewer mirrors deploy/profiles/default-profiles.yaml.
func securityReviewer() *v1alpha1.AgentProfile {
	return &v1alpha1.AgentProfile{
		Metadata: v1alpha1.ObjectMeta{Name: "security-reviewer", Namespace: "agent-orchestrator"},
		Spec: v1alpha1.AgentProfileSpec{
			Description: "Read-only security review.",
			Brain: v1alpha1.BrainSpec{
				Harness: "agy",
				Image:   "ghcr.io/b0bby31/tars/agy-brain:reviewer",
				Effort:  "high",
				Auth:    &v1alpha1.BrainAuthSpec{SecretMount: &v1alpha1.SecretMountAuth{SecretName: "reviewer-oauth"}},
			},
			Policy: "# Reviewer policy\nNever modify the repository.\n",
			Hands: v1alpha1.HandsSpec{
				Provider:     "agent-sandbox",
				Warmpool:     "agy-cluster-dev-pool-ro",
				Namespace:    "agent-sandboxes",
				WorkspaceDir: "/workspace/repo",
				ReadOnly:     true,
				AllowedTools: []string{"mcp(sandbox/read_file)", "mcp(sandbox/list_files)", "mcp(sandbox/search_files)"},
			},
			OutputSchema:   json.RawMessage(securityReviewerSchema),
			PromptTemplate: "Review {{branch_name}} in {{workspace_dir}}: {{prompt}}",
		},
	}
}

func newProfileEngine(t *testing.T, src ProfileSource, kube *fake.Clientset, hands *mockHandsProvider, opts ...EngineOption) (*Engine, *store.MemoryStore) {
	t.Helper()
	cfg := makeEngineTestConfig(t)
	memStore := store.NewMemoryStore()
	opts = append([]EngineOption{WithProfileSource(src)}, opts...)
	return NewEngine(cfg, memStore, kube, hands, opts...), memStore
}

func TestResolveProfileForSubmit(t *testing.T) {
	bad := func(mut func(*v1alpha1.AgentProfile)) *v1alpha1.AgentProfile {
		p := securityReviewer()
		mut(p)
		return p
	}
	src := &StaticProfileSource{
		Profiles: map[string]*v1alpha1.AgentProfile{
			"security-reviewer": securityReviewer(),
			"no-hands":          bad(func(p *v1alpha1.AgentProfile) { p.Spec.Hands.Provider = "none" }),
			"spawner-ok": bad(func(p *v1alpha1.AgentProfile) {
				p.Metadata.Name = "spawner-ok"
				p.Spec.Hands = v1alpha1.HandsSpec{Provider: "none"}
				p.Spec.Orchestration = &v1alpha1.OrchestrationSpec{
					AllowSpawn:           true,
					MaxChildren:          3,
					AllowedChildProfiles: []string{"security-reviewer"},
				}
			}),
			"spawner-with-hands": bad(func(p *v1alpha1.AgentProfile) {
				p.Spec.Orchestration = &v1alpha1.OrchestrationSpec{
					AllowSpawn:           true,
					AllowedChildProfiles: []string{"security-reviewer"},
				}
			}),
			"spawner-no-children": bad(func(p *v1alpha1.AgentProfile) {
				p.Spec.Hands = v1alpha1.HandsSpec{Provider: "none"}
				p.Spec.Orchestration = &v1alpha1.OrchestrationSpec{AllowSpawn: true}
			}),
			"spawner-self-child": bad(func(p *v1alpha1.AgentProfile) {
				p.Metadata.Name = "spawner-self-child"
				p.Spec.Hands = v1alpha1.HandsSpec{Provider: "none"}
				p.Spec.Orchestration = &v1alpha1.OrchestrationSpec{
					AllowSpawn:           true,
					AllowedChildProfiles: []string{"spawner-self-child"},
				}
			}),
			"spawner-nested": bad(func(p *v1alpha1.AgentProfile) {
				p.Spec.Hands = v1alpha1.HandsSpec{Provider: "none"}
				p.Spec.Orchestration = &v1alpha1.OrchestrationSpec{
					AllowSpawn:           true,
					AllowedChildProfiles: []string{"spawner-ok"},
				}
			}),
			"spawner-untrimmed-child": bad(func(p *v1alpha1.AgentProfile) {
				p.Spec.Hands = v1alpha1.HandsSpec{Provider: "none"}
				p.Spec.Orchestration = &v1alpha1.OrchestrationSpec{
					AllowSpawn:           true,
					AllowedChildProfiles: []string{" security-reviewer"},
				}
			}),
			"policy-from-missing": bad(func(p *v1alpha1.AgentProfile) {
				p.Spec.Policy = ""
				p.Spec.PolicyFrom = &v1alpha1.PolicyFromRef{SkillPackRef: "missing-policies", Path: "p.md"}
			}),
			"policy-from-ok": bad(func(p *v1alpha1.AgentProfile) {
				p.Spec.Policy = ""
				p.Spec.PolicyFrom = &v1alpha1.PolicyFromRef{SkillPackRef: "local-policies", Path: "policies/p.md"}
			}),
			"claude":       bad(func(p *v1alpha1.AgentProfile) { p.Spec.Brain.Harness = "claude" }),
			"bad-schema":   bad(func(p *v1alpha1.AgentProfile) { p.Spec.OutputSchema = json.RawMessage(`{"type": 12}`) }),
			"no-prompt":    bad(func(p *v1alpha1.AgentProfile) { p.Spec.PromptTemplate = "Review the repo" }),
			"empty-tool":   bad(func(p *v1alpha1.AgentProfile) { p.Spec.Hands.AllowedTools = []string{" "} }),
			"no-warm-pool": bad(func(p *v1alpha1.AgentProfile) { p.Spec.Hands.Warmpool = "" }),
		},
		SkillPacks: map[string]*v1alpha1.SkillPack{
			"local-policies": {
				Metadata: v1alpha1.ObjectMeta{Name: "local-policies", Namespace: "agent-orchestrator"},
				Spec: v1alpha1.SkillPackSpec{
					Source: v1alpha1.SkillPackSource{ConfigMapRef: &v1alpha1.ConfigMapRef{Name: "tars-local-skills"}},
				},
			},
		},
	}
	e, _ := newProfileEngine(t, src, fake.NewSimpleClientset(), &mockHandsProvider{})

	for _, name := range []string{"", "default", "security-reviewer", "policy-from-ok", "no-hands", "spawner-ok"} {
		if _, snapshot, _, err := e.resolveProfileForSubmit(name); err != nil || len(snapshot) == 0 {
			t.Errorf("%q: snapshot=%s err=%v", name, snapshot, err)
		}
	}
	if _, _, _, err := e.resolveProfileForSubmit("nope"); !errors.Is(err, ErrProfileNotFound) {
		t.Errorf("unknown profile: %v", err)
	}
	for _, name := range []string{"spawner-with-hands", "spawner-no-children", "spawner-self-child", "spawner-nested", "spawner-untrimmed-child", "policy-from-missing", "claude", "bad-schema", "no-prompt", "empty-tool", "no-warm-pool"} {
		if _, _, _, err := e.resolveProfileForSubmit(name); !errors.Is(err, ErrProfileNotRunnable) {
			t.Errorf("%s: want ErrProfileNotRunnable, got %v", name, err)
		}
	}
}

type unsyncedSource struct{ StaticProfileSource }

func (unsyncedSource) HasSynced() bool { return false }

func TestSubmitRejectsBeforeProfilesSync(t *testing.T) {
	e, _ := newProfileEngine(t, &unsyncedSource{}, fake.NewSimpleClientset(), &mockHandsProvider{})
	if _, err := e.SubmitTask(context.Background(), SubmitTaskRequest{Prompt: "x"}); !errors.Is(err, ErrProfilesNotSynced) {
		t.Fatalf("want ErrProfilesNotSynced, got %v", err)
	}
}

func TestDefaultProfileCRDOverridesBuiltin(t *testing.T) {
	custom := securityReviewer()
	custom.Metadata.Name = "default"
	e, _ := newProfileEngine(t, &StaticProfileSource{Profiles: map[string]*v1alpha1.AgentProfile{"default": custom}},
		fake.NewSimpleClientset(), &mockHandsProvider{})
	p, src, err := e.lookupProfile("default")
	if err != nil || src != profileSourceCRD || p.Spec.Brain.Image != custom.Spec.Brain.Image {
		t.Fatalf("lookup default: %+v %s %v", p, src, err)
	}
}

func TestProfileSnapshotIsolatesInFlightTasks(t *testing.T) {
	src := &StaticProfileSource{Profiles: map[string]*v1alpha1.AgentProfile{"security-reviewer": securityReviewer()}}
	e, memStore := newProfileEngine(t, src, fake.NewSimpleClientset(), &mockHandsProvider{},
		WithTaskIDGenerator(func() (string, error) { return "snap0001", nil }))
	if _, err := e.SubmitTask(context.Background(), SubmitTaskRequest{Prompt: "audit", Profile: "security-reviewer"}); err != nil {
		t.Fatal(err)
	}

	// The CR is edited and then deleted after submission.
	src.Profiles["security-reviewer"].Spec.OutputSchema = nil
	delete(src.Profiles, "security-reviewer")

	task, err := memStore.GetTask(context.Background(), "snap0001")
	if err != nil {
		t.Fatal(err)
	}
	spec, err := e.taskProfile(task)
	if err != nil {
		t.Fatalf("task profile after CR deletion: %v", err)
	}
	if len(spec.OutputSchema) == 0 || !spec.Hands.ReadOnly {
		t.Fatalf("snapshot lost settings: %+v", spec)
	}
}

func TestReadOnlyProfileProvisionsContractAndRunsReadOnly(t *testing.T) {
	src := &StaticProfileSource{Profiles: map[string]*v1alpha1.AgentProfile{"security-reviewer": securityReviewer()}}
	kube := fake.NewSimpleClientset()
	var job *batchv1.Job
	var cm *corev1.ConfigMap
	kube.PrependReactor("create", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
		job = a.(k8stesting.CreateAction).GetObject().(*batchv1.Job).DeepCopy()
		return false, nil, nil
	})
	kube.PrependReactor("create", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		cm = a.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap).DeepCopy()
		return false, nil, nil
	})
	hands := &mockHandsProvider{sandboxID: "ro-sandbox", readOnly: true}
	e, memStore := newProfileEngine(t, src, kube, hands, WithTaskIDGenerator(func() (string, error) { return "ro000001", nil }))
	ctx := context.Background()

	if _, err := e.SubmitTask(ctx, SubmitTaskRequest{Prompt: "check RBAC", Profile: "security-reviewer", BranchPrefix: "audit"}); err != nil {
		t.Fatal(err)
	}
	e.processQueuedTask(ctx, "ro000001")

	task, _ := memStore.GetTask(ctx, "ro000001")
	if task.Status != store.StatusRunning {
		t.Fatalf("status %s (%s)", task.Status, task.ErrorMessage)
	}
	if hands.claimReq.Warmpool != "agy-cluster-dev-pool-ro" || hands.claimReq.Namespace != "agent-sandboxes" {
		t.Fatalf("claim used %+v", hands.claimReq)
	}

	// Brain Contract in the ConfigMap.
	var caps contract.Capabilities
	if err := json.Unmarshal([]byte(cm.Data[contract.CapabilitiesFile]), &caps); err != nil {
		t.Fatal(err)
	}
	if !caps.DisableLocalTools || !caps.DisableWebTools || !caps.DisableSlashCommands ||
		!slices.Equal(caps.AllowedTools, securityReviewer().Spec.Hands.AllowedTools) {
		t.Fatalf("capabilities = %+v", caps)
	}
	if !json.Valid([]byte(cm.Data[contract.OutputSchemaFile])) || !strings.Contains(cm.Data[contract.OutputSchemaFile], "risk_level") {
		t.Fatalf("output_schema.json = %q", cm.Data[contract.OutputSchemaFile])
	}
	if cm.Data[contract.PolicyFile] != securityReviewer().Spec.Policy || cm.Data["GEMINI.md"] != securityReviewer().Spec.Policy {
		t.Fatal("inline policy not written to POLICY.md and GEMINI.md")
	}

	// Brain Job uses the profile's settings.
	pod := job.Spec.Template.Spec
	agy := pod.Containers[0]
	if agy.Image != "ghcr.io/b0bby31/tars/agy-brain:reviewer" || pod.InitContainers[0].Image != agy.Image {
		t.Fatalf("images: %s / %s", pod.InitContainers[0].Image, agy.Image)
	}
	env := map[string]string{}
	for _, v := range agy.Env {
		env[v.Name] = v.Value
	}
	if env["AGY_EFFORT"] != "high" || env["TASK_PROMPT"] != "Review audit/ro000001 in /workspace/repo: check RBAC" {
		t.Fatalf("agy env = %v", env)
	}
	if !slices.ContainsFunc(agy.VolumeMounts, func(m corev1.VolumeMount) bool { return m.MountPath == "/task-cfg" && m.ReadOnly }) {
		t.Fatal("agy container lacks read-only /task-cfg mount")
	}
	if !slices.ContainsFunc(pod.Volumes, func(v corev1.Volume) bool { return v.Secret != nil && v.Secret.SecretName == "reviewer-oauth" }) {
		t.Fatal("profile OAuth secret not mounted")
	}
}

func TestReadOnlyProfileFailsClosedOnWritableHands(t *testing.T) {
	src := &StaticProfileSource{Profiles: map[string]*v1alpha1.AgentProfile{"security-reviewer": securityReviewer()}}
	kube := fake.NewSimpleClientset()
	hands := &mockHandsProvider{sandboxID: "rw-sandbox", readOnly: false}
	e, memStore := newProfileEngine(t, src, kube, hands, WithTaskIDGenerator(func() (string, error) { return "ro000002", nil }))
	ctx := context.Background()

	if _, err := e.SubmitTask(ctx, SubmitTaskRequest{Prompt: "x", Profile: "security-reviewer"}); err != nil {
		t.Fatal(err)
	}
	e.processQueuedTask(ctx, "ro000002")

	task, _ := memStore.GetTask(ctx, "ro000002")
	if task.Status != store.StatusFailed || !strings.Contains(task.ErrorMessage, "HANDS_READ_ONLY") {
		t.Fatalf("status %s: %q", task.Status, task.ErrorMessage)
	}
	for _, a := range kube.Actions() {
		if a.GetVerb() == "create" {
			t.Fatalf("created %s despite writable Hands", a.GetResource().Resource)
		}
	}
	hands.mu.Lock()
	defer hands.mu.Unlock()
	if hands.termCalls == 0 && len(hands.deletedClaims) == 0 {
		t.Fatal("writable Hands claim was not released")
	}
}

func TestOutputSchemaValidationOnCompletion(t *testing.T) {
	for _, tc := range []struct {
		name, logs string
		want       store.TaskStatus
		wantErr    string
	}{
		{"valid result", `{"risk_level":"low","approved":true,"findings":[]}`, store.StatusSucceeded, ""},
		{"valid result after progress lines", "scanning...\n" + `{"risk_level":"high","approved":false,"findings":[{"severity":"high","file":"a.yaml","summary":"privileged"}]}`, store.StatusSucceeded, ""},
		{"schema violation", `{"risk_level":"spicy","approved":true,"findings":[]}`, store.StatusFailed, "outputSchema"},
		{"missing required field", `{"risk_level":"low","findings":[]}`, store.StatusFailed, "outputSchema"},
		{"no JSON at all", "I reviewed it and it looks fine.", store.StatusFailed, "no JSON object"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &StaticProfileSource{Profiles: map[string]*v1alpha1.AgentProfile{"security-reviewer": securityReviewer()}}
			taskID := "val00001"
			pod := makeBrainPod("agent-orchestrator", "agy-brain-"+taskID+"-pod", taskID, corev1.PodSucceeded)
			job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "agy-brain-" + taskID, Namespace: "agent-orchestrator"}}
			e, memStore := newProfileEngine(t, src, fake.NewSimpleClientset(pod, job), &mockHandsProvider{},
				WithPodLogReader(func(context.Context, string, string, string) (string, error) { return tc.logs, nil }))
			snapshot, _ := json.Marshal(securityReviewer().Spec)
			now := time.Now().UTC()
			if err := memStore.CreateTask(context.Background(), &store.Task{
				TaskID: taskID, Profile: "security-reviewer", Status: store.StatusRunning, Prompt: "p",
				BranchPrefix: "feat", TimeoutSeconds: 600, BrainJobName: "agy-brain-" + taskID,
				CreatedAt: now, StartedAt: &now, RunningAt: &now, ProfileSpec: snapshot,
			}); err != nil {
				t.Fatal(err)
			}

			if err := e.ReconcileOnce(context.Background()); err != nil {
				t.Fatal(err)
			}
			got, _ := memStore.GetTask(context.Background(), taskID)
			if got.Status != tc.want || !strings.Contains(got.ErrorMessage, tc.wantErr) {
				t.Fatalf("status %s, error %q", got.Status, got.ErrorMessage)
			}
			if tc.want == store.StatusSucceeded && len(got.ResultJSON) == 0 {
				t.Fatal("validated result_json not stored")
			}
			if tc.want == store.StatusFailed && len(got.ResultJSON) != 0 {
				t.Fatalf("invalid result stored as result_json: %s", got.ResultJSON)
			}
			if got.LogsText == nil || *got.LogsText != tc.logs {
				t.Fatal("logs not archived")
			}
		})
	}
}

func TestRenderPrompt(t *testing.T) {
	got := renderPrompt("{{prompt}} | {{task_id}} {{branch_name}} {{workspace_dir}}", "fix {{task_id}}", "feat", "t1", "")
	if want := "fix {{task_id}} | t1 feat/t1 /workspace/repo"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if got := renderPrompt("", "do it", "feat", "t1", "/w"); got != BuildTaskInstruction("do it", "feat", "t1", "/w") {
		t.Fatalf("empty template should keep the default instruction: %q", got)
	}
}

func TestCapabilitiesForDefaults(t *testing.T) {
	rw := capabilitiesFor(&v1alpha1.AgentProfileSpec{})
	ro := capabilitiesFor(&v1alpha1.AgentProfileSpec{Hands: v1alpha1.HandsSpec{ReadOnly: true}})
	if !slices.Equal(rw.AllowedTools, []string{"mcp(sandbox/*)"}) || !slices.Equal(ro.AllowedTools, readOnlyHandsTools) {
		t.Fatalf("rw=%v ro=%v", rw.AllowedTools, ro.AllowedTools)
	}
	if !rw.DisableLocalTools || !rw.DisableWebTools || !rw.DisableSlashCommands {
		t.Fatalf("lockdown not applied: %+v", rw)
	}
}

func TestHandsReadOnlyDetection(t *testing.T) {
	env := func(kv ...string) []corev1.EnvVar {
		var out []corev1.EnvVar
		for i := 0; i < len(kv); i += 2 {
			out = append(out, corev1.EnvVar{Name: kv[i], Value: kv[i+1]})
		}
		return out
	}
	for name, tc := range map[string]struct {
		containers []corev1.Container
		want       bool
	}{
		"read-only":       {[]corev1.Container{{Name: "hands", Env: env("HANDS_READ_ONLY", "true")}}, true},
		"writable":        {[]corev1.Container{{Name: "hands", Env: env("HANDS_READ_ONLY", "false")}}, false},
		"unset":           {[]corev1.Container{{Name: "hands"}}, false},
		"sidecar has it":  {[]corev1.Container{{Name: "hands"}, {Name: "proxy", Env: env("HANDS_READ_ONLY", "true")}}, false},
		"single, renamed": {[]corev1.Container{{Name: "mcp", Env: env("HANDS_READ_ONLY", "1")}}, true},
		"from secret": {[]corev1.Container{{Name: "hands", Env: []corev1.EnvVar{{
			Name: "HANDS_READ_ONLY", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{}},
		}}}}, false},
	} {
		if got := handsReadOnly(tc.containers); got != tc.want {
			t.Errorf("%s: got %v", name, got)
		}
	}
}

func TestInformerProfileSourceSeesCRChangesLive(t *testing.T) {
	scheme := runtime.NewScheme()
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		AgentProfileGVR: "AgentProfileList",
		SkillPackGVR:    "SkillPackList",
	})
	src := NewInformerProfileSource(client, "agent-orchestrator", 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src.Start(ctx)
	waitFor(t, "informer sync", src.HasSynced)

	e, _ := newProfileEngine(t, src, fake.NewSimpleClientset(), &mockHandsProvider{})
	if _, _, _, err := e.resolveProfileForSubmit("security-reviewer"); !errors.Is(err, ErrProfileNotFound) {
		t.Fatalf("before apply: %v", err)
	}

	obj := toUnstructured(t, securityReviewer())
	if _, err := client.Resource(AgentProfileGVR).Namespace("agent-orchestrator").Create(ctx, obj, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "profile visible", func() bool {
		_, _, _, err := e.resolveProfileForSubmit("security-reviewer")
		return err == nil
	})
	infos := e.ListProfiles()
	if len(infos) != 2 || infos[1].Name != "security-reviewer" || !infos[1].Runnable || infos[1].Source != profileSourceCRD {
		t.Fatalf("ListProfiles = %+v", infos)
	}

	if err := client.Resource(AgentProfileGVR).Namespace("agent-orchestrator").Delete(ctx, "security-reviewer", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "profile removed", func() bool {
		_, _, _, err := e.resolveProfileForSubmit("security-reviewer")
		return errors.Is(err, ErrProfileNotFound)
	})
}

func TestProfilesEndpointAndReadiness(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	src := &StaticProfileSource{Profiles: map[string]*v1alpha1.AgentProfile{
		"security-reviewer": securityReviewer(),
		"orchestrator": func() *v1alpha1.AgentProfile {
			p := securityReviewer()
			p.Metadata.Name = "orchestrator"
			p.Spec.Hands = v1alpha1.HandsSpec{Provider: "none"}
			p.Spec.Brain.Skills = []v1alpha1.SkillRef{{SkillPackRef: "core-workflows", Path: "skills/planning"}}
			return p
		}(),
	}}
	e := NewEngine(cfg, store.NewMemoryStore(), fake.NewSimpleClientset(), &mockHandsProvider{}, WithProfileSource(src))
	srv := httptest.NewServer(NewServer(cfg, e, store.NewMemoryStore(), nil, WithProfileLister(e)))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/v1/profiles")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /v1/profiles = %d", resp.StatusCode)
	}

	resp, err = http.DefaultClient.Do(newAuthedRequest(http.MethodGet, srv.URL+"/v1/profiles", nil, cfg.APIToken))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body struct{ Profiles []ProfileInfo }
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	byName := map[string]ProfileInfo{}
	for _, p := range body.Profiles {
		byName[p.Name] = p
	}
	if d := byName["default"]; d.Source != profileSourceBuiltin || !d.Runnable {
		t.Fatalf("default = %+v", d)
	}
	if sr := byName["security-reviewer"]; !sr.Runnable || !sr.Hands.ReadOnly || len(sr.OutputSchema) == 0 {
		t.Fatalf("security-reviewer = %+v", sr)
	}
	o := byName["orchestrator"]
	joined := strings.Join(o.Problems, ";")
	if o.Runnable || !strings.Contains(joined, `SkillPack "core-workflows" not found`) {
		t.Fatalf("orchestrator = %+v", o)
	}

	// Readiness waits for the profile cache.
	notSynced := NewEngine(cfg, store.NewMemoryStore(), fake.NewSimpleClientset(), &mockHandsProvider{}, WithProfileSource(&unsyncedSource{}))
	srv2 := httptest.NewServer(NewServer(cfg, notSynced, store.NewMemoryStore(), nil, WithProfileLister(notSynced)))
	defer srv2.Close()
	ready, err := http.Get(srv2.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	ready.Body.Close()
	if ready.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz before sync = %d", ready.StatusCode)
	}
}

func toUnstructured(t *testing.T, p *v1alpha1.AgentProfile) *unstructured.Unstructured {
	t.Helper()
	p.TypeMeta = v1alpha1.TypeMeta{APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindAgentProfile}
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	u := &unstructured.Unstructured{}
	if err := u.UnmarshalJSON(raw); err != nil {
		t.Fatal(err)
	}
	return u
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestStarterProfilesManifest keeps deploy/profiles in step with what this
// orchestrator can run.
func TestStarterProfilesManifest(t *testing.T) {
	f, err := os.Open("../../deploy/profiles/default-profiles.yaml")
	if errors.Is(err, os.ErrNotExist) {
		// Container builds run tests without deploy/ (see .dockerignore).
		t.Skip("deploy/profiles not present in this build context")
	}
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	profiles := map[string]*v1alpha1.AgentProfile{}
	skillPacks := map[string]*v1alpha1.SkillPack{}
	configMaps := map[string]map[string]string{}
	dec := utilyaml.NewYAMLOrJSONDecoder(f, 4096)
	for {
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			t.Fatal(err)
		}
		var meta v1alpha1.TypeMeta
		if err := json.Unmarshal(raw, &meta); err != nil {
			t.Fatal(err)
		}
		switch meta.Kind {
		case v1alpha1.KindAgentProfile:
			var p v1alpha1.AgentProfile
			if err := json.Unmarshal(raw, &p); err != nil {
				t.Fatal(err)
			}
			profiles[p.Metadata.Name] = &p
		case v1alpha1.KindSkillPack:
			var sp v1alpha1.SkillPack
			if err := json.Unmarshal(raw, &sp); err != nil {
				t.Fatal(err)
			}
			skillPacks[sp.Metadata.Name] = &sp
		case "ConfigMap":
			var cm corev1.ConfigMap
			if err := json.Unmarshal(raw, &cm); err != nil {
				t.Fatal(err)
			}
			configMaps[cm.Name] = cm.Data
		}
	}

	e, _ := newProfileEngine(t, &StaticProfileSource{Profiles: profiles, SkillPacks: skillPacks}, fake.NewSimpleClientset(), &mockHandsProvider{})
	want := map[string]bool{"k8s-gitops": true, "security-reviewer": true, "tdd-implementer": true, "orchestrator": true}
	if len(profiles) != len(want) {
		t.Fatalf("profiles in manifest: %d, want %d", len(profiles), len(want))
	}
	for name, runnable := range want {
		p, ok := profiles[name]
		if !ok {
			t.Fatalf("profile %s missing from manifest", name)
		}
		if problems := e.profileProblems(p); (len(problems) == 0) != runnable {
			t.Errorf("%s: runnable=%v, problems=%v", name, len(problems) == 0, problems)
		}
		// Keep every ConfigMap-backed SkillPack's keys synced with skills/local/.
		manifest := skillsManifestFor(&p.Spec)
		if manifest == nil {
			continue
		}
		checkCM := func(packName, srcPath string, isSkill bool) {
			sp := skillPacks[packName]
			if sp == nil || sp.Spec.Source.ConfigMapRef == nil {
				return
			}
			cmData := configMaps[sp.Spec.Source.ConfigMapRef.Name]
			key := strings.ReplaceAll(srcPath, "/", "--")
			if isSkill {
				key += "--SKILL.md"
			}
			got, ok := cmData[key]
			if !ok {
				t.Errorf("%s references %s/%s, missing key %q in ConfigMap %s", name, packName, srcPath, key, sp.Spec.Source.ConfigMapRef.Name)
				return
			}
			localPath := "../../skills/local/" + srcPath
			if isSkill {
				localPath += "/SKILL.md"
			}
			localBytes, err := os.ReadFile(localPath)
			if err != nil {
				t.Errorf("read %s: %v", localPath, err)
				return
			}
			if got != string(localBytes) {
				t.Errorf("ConfigMap %s[%q] drifted from %s", sp.Spec.Source.ConfigMapRef.Name, key, localPath)
			}
		}
		if manifest.PolicyFrom != nil {
			checkCM(manifest.PolicyFrom.SkillPack, manifest.PolicyFrom.SourcePath, false)
		}
		for _, s := range manifest.Skills {
			checkCM(s.SkillPack, s.SourcePath, !s.IsRule())
		}
	}
	sr := profiles["security-reviewer"].Spec
	if !sr.Hands.ReadOnly || sr.Hands.Warmpool != "agy-cluster-dev-pool-ro" || len(sr.OutputSchema) == 0 {
		t.Fatalf("security-reviewer must be read-only with an output schema: %+v", sr.Hands)
	}
	if err := validateResult(sr.OutputSchema, json.RawMessage(`{"risk_level":"low","approved":true,"findings":[]}`)); err != nil {
		t.Fatalf("security-reviewer schema rejects a valid result: %v", err)
	}
}
