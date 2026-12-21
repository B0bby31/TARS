package orchestrator

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	store "github.com/b0bby31/tars/internal/taskstore"
	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
)

func TestBrainSettingsAuth(t *testing.T) {
	e, _ := newProfileEngine(t, &StaticProfileSource{}, fake.NewSimpleClientset(), &mockHandsProvider{})
	defaultOAuth := e.cfg.OAuthSecretName

	for name, tc := range map[string]struct {
		auth          *v1alpha1.BrainAuthSpec
		wantOAuth     string
		wantEnvSecret string
	}{
		"no auth uses the orchestrator default": {nil, defaultOAuth, ""},
		"secretMount": {
			&v1alpha1.BrainAuthSpec{SecretMount: &v1alpha1.SecretMountAuth{SecretName: " reviewer-oauth "}},
			"reviewer-oauth", "",
		},
		"secretEnvRef only gets no OAuth bundle": {
			&v1alpha1.BrainAuthSpec{SecretEnvRef: &v1alpha1.SecretEnvRefAuth{SecretName: "claude-api-key"}},
			"", "claude-api-key",
		},
		"both": {
			&v1alpha1.BrainAuthSpec{
				SecretMount:  &v1alpha1.SecretMountAuth{SecretName: "oauth"},
				SecretEnvRef: &v1alpha1.SecretEnvRefAuth{SecretName: "keys"},
			},
			"oauth", "keys",
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := e.brainSettings(&v1alpha1.AgentProfileSpec{Brain: v1alpha1.BrainSpec{Image: "img", Auth: tc.auth}})
			if got.OAuthSecretName != tc.wantOAuth || got.EnvSecretName != tc.wantEnvSecret {
				t.Fatalf("oauth=%q env=%q, want %q/%q", got.OAuthSecretName, got.EnvSecretName, tc.wantOAuth, tc.wantEnvSecret)
			}
		})
	}
}

func TestBrainJobWithoutOAuthSecretHasNoOAuthVolume(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	job := BuildBrainJobWithSettings(cfg, BrainSettings{Image: "img", EnvSecretName: "claude-api-key"},
		"t1", "agy-brain-t1", "task-cfg-t1", "prompt", 60)
	pod := job.Spec.Template.Spec

	for _, v := range pod.Volumes {
		if v.Name == "oauth-seed" {
			t.Fatalf("oauth-seed volume present: %+v", v)
		}
		if v.Secret != nil && v.Secret.SecretName == "" {
			t.Fatalf("volume %s references an empty Secret name", v.Name)
		}
	}
	for _, m := range pod.InitContainers[0].VolumeMounts {
		if m.Name == "oauth-seed" {
			t.Fatal("seed-home still mounts /oauth-seed")
		}
	}
	envFrom := pod.Containers[0].EnvFrom
	if len(envFrom) != 1 || envFrom[0].SecretRef == nil || envFrom[0].SecretRef.Name != "claude-api-key" {
		t.Fatalf("agy envFrom = %+v", envFrom)
	}
	// Every mount must still resolve to a volume.
	volumes := map[string]bool{}
	for _, v := range pod.Volumes {
		volumes[v.Name] = true
	}
	for _, c := range append(pod.InitContainers, pod.Containers...) {
		for _, m := range c.VolumeMounts {
			if !volumes[m.Name] {
				t.Fatalf("%s mounts unknown volume %s", c.Name, m.Name)
			}
		}
	}

	withOAuth := BuildBrainJobWithSettings(cfg, BrainSettings{Image: "img", OAuthSecretName: "agy-oauth-bundle"},
		"t2", "agy-brain-t2", "task-cfg-t2", "prompt", 60).Spec.Template.Spec
	if !slices.ContainsFunc(withOAuth.Volumes, func(v corev1.Volume) bool {
		return v.Name == "oauth-seed" && v.Secret.SecretName == "agy-oauth-bundle"
	}) {
		t.Fatal("OAuth profile lost its oauth-seed volume")
	}
}

func TestProfileProblemsRejectEmptySecretNames(t *testing.T) {
	e, _ := newProfileEngine(t, &StaticProfileSource{}, fake.NewSimpleClientset(), &mockHandsProvider{})
	for _, auth := range []*v1alpha1.BrainAuthSpec{
		{SecretMount: &v1alpha1.SecretMountAuth{SecretName: " "}},
		{SecretEnvRef: &v1alpha1.SecretEnvRefAuth{}},
	} {
		p := securityReviewer()
		p.Spec.Brain.Auth = auth
		if problems := e.profileProblems(p); !strings.Contains(strings.Join(problems, ";"), "secretName must be set") {
			t.Errorf("auth %+v: problems = %v", auth, problems)
		}
	}
}

func TestExtractResultJSONTrailingObject(t *testing.T) {
	pretty := "{\n  \"risk_level\": \"low\",\n  \"findings\": [\n    {\"file\": \"a\"}\n  ]\n}"
	for name, tc := range map[string]struct {
		logs string
		want string // "" means no result
	}{
		"single object":                   {`{"a":1}`, `{"a":1}`},
		"single-line after progress":      {"warming up\nreading files\n{\"a\":1}", `{"a":1}`},
		"pretty-printed after progress":   {"warning: slow model\n" + pretty, pretty},
		"pretty-printed with stray brace": {"{not json\nmore progress\n" + pretty + "\n", pretty},
		"no trailing object":              {"done\n{\"a\":1}\nall good", ""},
		"truncated object":                {"progress\n{\n  \"a\": 1,\n", ""},
		"array is not an object":          {"progress\n[1, 2]", ""},
	} {
		t.Run(name, func(t *testing.T) {
			got := string(extractResultJSON(tc.logs))
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestHandsReadOnlyLastEntryWins(t *testing.T) {
	env := func(vals ...string) []corev1.EnvVar {
		var out []corev1.EnvVar
		for _, v := range vals {
			out = append(out, corev1.EnvVar{Name: "HANDS_READ_ONLY", Value: v})
		}
		return out
	}
	fromSecret := corev1.EnvVar{Name: "HANDS_READ_ONLY", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{}}}

	for name, tc := range map[string]struct {
		env  []corev1.EnvVar
		want bool
	}{
		"true then false":     {env("true", "false"), false},
		"false then true":     {env("false", "true"), true},
		"true then valueFrom": {append(env("true"), fromSecret), false},
		"valueFrom then true": {append([]corev1.EnvVar{fromSecret}, env("true")...), true},
	} {
		if got := handsReadOnly([]corev1.Container{{Name: "hands", Env: tc.env}}); got != tc.want {
			t.Errorf("%s: got %v, want %v", name, got, tc.want)
		}
	}
}

func TestEnforceOutputSchemaFailsClosedOnCorruptSnapshot(t *testing.T) {
	taskID := "corrupt1"
	pod := makeBrainPod("agent-orchestrator", "agy-brain-"+taskID+"-pod", taskID, corev1.PodSucceeded)
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "agy-brain-" + taskID, Namespace: "agent-orchestrator"}}
	e, memStore := newProfileEngine(t, &StaticProfileSource{}, fake.NewSimpleClientset(pod, job), &mockHandsProvider{},
		WithPodLogReader(func(context.Context, string, string, string) (string, error) { return `{"ok":true}`, nil }))
	now := time.Now().UTC()
	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID: taskID, Profile: "security-reviewer", Status: store.StatusRunning, Prompt: "p",
		BranchPrefix: "feat", TimeoutSeconds: 600, BrainJobName: "agy-brain-" + taskID,
		CreatedAt: now, StartedAt: &now, RunningAt: &now, ProfileSpec: json.RawMessage(`{"brain": "not an object"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	got, _ := memStore.GetTask(context.Background(), taskID)
	if got.Status != store.StatusFailed || !strings.Contains(got.ErrorMessage, "cannot validate result") || len(got.ResultJSON) != 0 {
		t.Fatalf("status %s, error %q, result %s", got.Status, got.ErrorMessage, got.ResultJSON)
	}
}

func TestProfileSchemaAndPolicyEdgeCases(t *testing.T) {
	e, _ := newProfileEngine(t, &StaticProfileSource{}, fake.NewSimpleClientset(), &mockHandsProvider{})

	for name, schema := range map[string]string{
		"null":           `null`,
		"trailing token": `{"type": "object"} {"type": "string"}`,
		"array":          `[{"type": "object"}]`,
	} {
		p := securityReviewer()
		p.Spec.OutputSchema = json.RawMessage(schema)
		if problems := e.profileProblems(p); !strings.Contains(strings.Join(problems, ";"), "outputSchema") {
			t.Errorf("%s schema accepted: %v", name, problems)
		}
	}

	p := securityReviewer()
	p.Spec.PolicyFrom = &v1alpha1.PolicyFromRef{SkillPackRef: "local-policies", Path: "p.md"}
	if problems := e.profileProblems(p); len(problems) != 0 {
		t.Fatalf("inline policy + policyFrom should stay runnable: %v", problems)
	}
	if warnings := e.profileWarnings(p); !slices.Contains(warnings, "both policy and policyFrom are set; policyFrom is ignored") {
		t.Fatalf("warnings = %v", warnings)
	}
}
