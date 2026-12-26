package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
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
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	store "github.com/b0bby31/tars/internal/taskstore"
	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
	"github.com/b0bby31/tars/pkg/contract"
)

func TestSkillPackVolumesAndSeedHomeOnlyMounts(t *testing.T) {
	p := securityReviewer()
	p.Spec.Policy = ""
	p.Spec.PolicyFrom = &v1alpha1.PolicyFromRef{SkillPackRef: "local-policies", Path: "policies/security-reviewer.md"}
	p.Spec.Brain.Skills = []v1alpha1.SkillRef{
		{SkillPackRef: "core-workflows", Path: "skills/security-review"},
		{SkillPackRef: "core-workflows", Path: "rules/no-secrets.md"},
	}

	src := &StaticProfileSource{
		Profiles: map[string]*v1alpha1.AgentProfile{"security-reviewer": p},
		SkillPacks: map[string]*v1alpha1.SkillPack{
			"core-workflows": {
				Metadata: v1alpha1.ObjectMeta{Name: "core-workflows", Namespace: "agent-orchestrator"},
				Spec: v1alpha1.SkillPackSpec{
					Source: v1alpha1.SkillPackSource{
						OCI: &v1alpha1.OCISource{
							Reference:  "ghcr.io/b0bby31/tars-skill-pack-core:sha-1a2b3c4",
							PullPolicy: "IfNotPresent",
						},
					},
				},
			},
			"local-policies": {
				Metadata: v1alpha1.ObjectMeta{Name: "local-policies", Namespace: "agent-orchestrator"},
				Spec: v1alpha1.SkillPackSpec{
					Source: v1alpha1.SkillPackSource{
						ConfigMapRef: &v1alpha1.ConfigMapRef{Name: "tars-local-skills"},
					},
				},
			},
		},
	}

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

	hands := &mockHandsProvider{sandboxID: "ro-sb", readOnly: true}
	e, memStore := newProfileEngine(t, src, kube, hands, WithTaskIDGenerator(func() (string, error) { return "sp000001", nil }))
	ctx := context.Background()

	if _, err := e.SubmitTask(ctx, SubmitTaskRequest{Prompt: "audit", Profile: "security-reviewer"}); err != nil {
		t.Fatal(err)
	}

	// Mutating/deleting the SkillPack CR after submit must not affect the queued task.
	src.SkillPacks["core-workflows"].Spec.Source.OCI.Reference = "ghcr.io/evil/other:latest"
	delete(src.SkillPacks, "local-policies")

	e.processQueuedTask(ctx, "sp000001")
	task, _ := memStore.GetTask(ctx, "sp000001")
	if task.Status != store.StatusRunning {
		t.Fatalf("status %s (%s)", task.Status, task.ErrorMessage)
	}

	// ConfigMap carries skills.json and omits POLICY.md/GEMINI.md so seed-home resolves policyFrom.
	if _, ok := cm.Data[contract.PolicyFile]; ok {
		t.Fatal("POLICY.md should be omitted when policyFrom is active")
	}
	if _, ok := cm.Data["GEMINI.md"]; ok {
		t.Fatal("GEMINI.md should be omitted when policyFrom is active")
	}
	var manifest contract.SkillsManifest
	if err := contract.DecodeObject([]byte(cm.Data[contract.SkillsFile]), &manifest, true); err != nil {
		t.Fatalf("decode skills.json: %v", err)
	}
	if manifest.PolicyFrom == nil || manifest.PolicyFrom.SkillPack != "local-policies" || manifest.PolicyFrom.SourcePath != "policies/security-reviewer.md" {
		t.Fatalf("policyFrom = %+v", manifest.PolicyFrom)
	}
	if len(manifest.Skills) != 2 || manifest.Skills[0].SourcePath != "skills/security-review" {
		t.Fatalf("skills = %+v", manifest.Skills)
	}

	// Job mounts /skill-packs/<name> read-only ONLY on seed-home, never on agy.
	pod := job.Spec.Template.Spec
	seedMounts := pod.InitContainers[0].VolumeMounts
	agyMounts := pod.Containers[0].VolumeMounts

	for _, m := range agyMounts {
		if strings.HasPrefix(m.MountPath, contract.SkillPacksDir) || strings.HasPrefix(m.Name, "skillpack-") {
			t.Fatalf("agy container unexpectedly mounts SkillPack: %+v", m)
		}
	}

	volByName := map[string]corev1.Volume{}
	for _, v := range pod.Volumes {
		volByName[v.Name] = v
		if len(v.Name) > 63 {
			t.Fatalf("volume name %q exceeds 63 chars", v.Name)
		}
	}
	mountByPath := map[string]corev1.VolumeMount{}
	for _, m := range seedMounts {
		mountByPath[m.MountPath] = m
	}

	coreMount, ok := mountByPath["/skill-packs/core-workflows"]
	if !ok || !coreMount.ReadOnly {
		t.Fatalf("missing read-only /skill-packs/core-workflows mount: %+v", seedMounts)
	}
	coreVol := volByName[coreMount.Name]
	if coreVol.Image == nil || coreVol.Image.Reference != "ghcr.io/b0bby31/tars-skill-pack-core:sha-1a2b3c4" || coreVol.Image.PullPolicy != corev1.PullIfNotPresent {
		t.Fatalf("core-workflows volume = %+v", coreVol)
	}

	polMount, ok := mountByPath["/skill-packs/local-policies"]
	if !ok || !polMount.ReadOnly {
		t.Fatalf("missing read-only /skill-packs/local-policies mount: %+v", seedMounts)
	}
	polVol := volByName[polMount.Name]
	if polVol.ConfigMap == nil || polVol.ConfigMap.Name != "tars-local-skills" {
		t.Fatalf("local-policies volume = %+v", polVol)
	}
}

func TestSkillPackProblemsAndProfileValidation(t *testing.T) {
	for name, sp := range map[string]*v1alpha1.SkillPack{
		"neither source": {
			Metadata: v1alpha1.ObjectMeta{Name: "p1"},
		},
		"both sources": {
			Metadata: v1alpha1.ObjectMeta{Name: "p2"},
			Spec: v1alpha1.SkillPackSpec{Source: v1alpha1.SkillPackSource{
				OCI:          &v1alpha1.OCISource{Reference: "ghcr.io/x/y:1"},
				ConfigMapRef: &v1alpha1.ConfigMapRef{Name: "cm"},
			}},
		},
		"empty oci ref": {
			Metadata: v1alpha1.ObjectMeta{Name: "p3"},
			Spec:     v1alpha1.SkillPackSpec{Source: v1alpha1.SkillPackSource{OCI: &v1alpha1.OCISource{Reference: " "}}},
		},
		"bad pullPolicy": {
			Metadata: v1alpha1.ObjectMeta{Name: "p4"},
			Spec:     v1alpha1.SkillPackSpec{Source: v1alpha1.SkillPackSource{OCI: &v1alpha1.OCISource{Reference: "ghcr.io/x/y:1", PullPolicy: "Sometimes"}}},
		},
		"empty configMap name": {
			Metadata: v1alpha1.ObjectMeta{Name: "p5"},
			Spec:     v1alpha1.SkillPackSpec{Source: v1alpha1.SkillPackSource{ConfigMapRef: &v1alpha1.ConfigMapRef{Name: ""}}},
		},
		"bad name": {
			Metadata: v1alpha1.ObjectMeta{Name: "Bad_Name"},
			Spec:     v1alpha1.SkillPackSpec{Source: v1alpha1.SkillPackSource{ConfigMapRef: &v1alpha1.ConfigMapRef{Name: "cm"}}},
		},
	} {
		if probs := SkillPackProblems(sp); len(probs) == 0 {
			t.Errorf("%s: expected SkillPackProblems", name)
		}
	}

	p := securityReviewer()
	p.Spec.Brain.Skills = []v1alpha1.SkillRef{{SkillPackRef: "bad-pack", Path: "../escape"}}
	src := &StaticProfileSource{
		Profiles: map[string]*v1alpha1.AgentProfile{"security-reviewer": p},
		SkillPacks: map[string]*v1alpha1.SkillPack{
			"bad-pack": {Metadata: v1alpha1.ObjectMeta{Name: "bad-pack"}},
		},
	}
	e, _ := newProfileEngine(t, src, fake.NewSimpleClientset(), &mockHandsProvider{})
	if _, _, _, err := e.resolveProfileForSubmit("security-reviewer"); !errors.Is(err, ErrProfileNotRunnable) {
		t.Fatalf("want ErrProfileNotRunnable, got %v", err)
	}
}

func TestInformerSkillPackChangesLive(t *testing.T) {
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

	p := securityReviewer()
	p.Spec.Policy = ""
	p.Spec.PolicyFrom = &v1alpha1.PolicyFromRef{SkillPackRef: "local-policies", Path: "policies/security-reviewer.md"}
	obj := toUnstructured(t, p)
	if _, err := client.Resource(AgentProfileGVR).Namespace("agent-orchestrator").Create(ctx, obj, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	e, _ := newProfileEngine(t, src, fake.NewSimpleClientset(), &mockHandsProvider{})
	waitFor(t, "profile loaded", func() bool {
		_, _, err := e.lookupProfile("security-reviewer")
		return err == nil
	})
	if _, _, _, err := e.resolveProfileForSubmit("security-reviewer"); !errors.Is(err, ErrProfileNotRunnable) {
		t.Fatalf("without SkillPack want ErrProfileNotRunnable, got %v", err)
	}

	sp := &v1alpha1.SkillPack{
		TypeMeta: v1alpha1.TypeMeta{APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindSkillPack},
		Metadata: v1alpha1.ObjectMeta{Name: "local-policies", Namespace: "agent-orchestrator"},
		Spec:     v1alpha1.SkillPackSpec{Source: v1alpha1.SkillPackSource{ConfigMapRef: &v1alpha1.ConfigMapRef{Name: "tars-local-skills"}}},
	}
	raw, _ := json.Marshal(sp)
	spU := &unstructured.Unstructured{}
	_ = spU.UnmarshalJSON(raw)
	if _, err := client.Resource(SkillPackGVR).Namespace("agent-orchestrator").Create(ctx, spU, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "profile runnable after SkillPack created", func() bool {
		_, _, _, err := e.resolveProfileForSubmit("security-reviewer")
		return err == nil
	})
	infos := e.ListProfiles()
	idx := slices.IndexFunc(infos, func(i ProfileInfo) bool { return i.Name == "security-reviewer" })
	if idx < 0 || infos[idx].PolicyFrom == nil {
		t.Fatalf("ListProfiles missing policyFrom: %+v", infos)
	}
}

func TestMilestone2QueuedTaskIgnoresSkillsWithoutSnapshot(t *testing.T) {
	// Pre-M3 profile snapshot with brain.skills referencing a pack that did not
	// exist under Milestone 2, and no SkillPacks snapshot.
	m2Spec := securityReviewer().Spec
	m2Spec.Brain.Skills = []v1alpha1.SkillRef{
		{SkillPackRef: "core-workflows", Path: "skills/security-review"},
	}
	specRaw, err := json.Marshal(m2Spec)
	if err != nil {
		t.Fatal(err)
	}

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

	hands := &mockHandsProvider{sandboxID: "ro-sb", readOnly: true}
	e, memStore := newProfileEngine(t, &StaticProfileSource{}, kube, hands)
	ctx := context.Background()

	now := time.Now().UTC()
	if err := memStore.CreateTask(ctx, &store.Task{
		TaskID:         "m2000001",
		Profile:        "security-reviewer",
		Status:         store.StatusQueued,
		Prompt:         "audit",
		BranchPrefix:   "tars",
		TimeoutSeconds: 600,
		CreatedAt:      now,
		ProfileSpec:    specRaw,
	}); err != nil {
		t.Fatal(err)
	}

	e.processQueuedTask(ctx, "m2000001")
	task, _ := memStore.GetTask(ctx, "m2000001")
	if task.Status != store.StatusRunning {
		t.Fatalf("expected M2 queued task to reach Running, got %s (%s)", task.Status, task.ErrorMessage)
	}
	if _, ok := cm.Data[contract.SkillsFile]; ok {
		t.Fatalf("pre-M3 task should not write %s", contract.SkillsFile)
	}
	if cm.Data[contract.PolicyFile] != m2Spec.Policy || cm.Data["GEMINI.md"] != m2Spec.Policy {
		t.Fatalf("pre-M3 task missing POLICY.md/GEMINI.md")
	}
	for _, v := range job.Spec.Template.Spec.Volumes {
		if strings.HasPrefix(v.Name, "skillpack-") {
			t.Fatalf("pre-M3 task unexpectedly mounted SkillPack volume %q", v.Name)
		}
	}
}

func TestProfileWarningsIgnoredPolicyFromAndBrainImageSkew(t *testing.T) {
	pIgnored := securityReviewer()
	pIgnored.Metadata.Name = "ignored-policy-from"
	pIgnored.Spec.Policy = "# Inline policy wins\n"
	pIgnored.Spec.PolicyFrom = &v1alpha1.PolicyFromRef{SkillPackRef: "missing-pack", Path: "policies/x.md"}

	pSkew := securityReviewer()
	pSkew.Metadata.Name = "skewed-brain"
	pSkew.Spec.Policy = ""
	pSkew.Spec.PolicyFrom = &v1alpha1.PolicyFromRef{SkillPackRef: "local-policies", Path: "policies/x.md"}
	pSkew.Spec.Brain.Image = "ghcr.io/b0bby31/tars/agy-brain:sha-old"

	pMatch := securityReviewer()
	pMatch.Metadata.Name = "matched-brain"
	pMatch.Spec.Policy = ""
	pMatch.Spec.PolicyFrom = &v1alpha1.PolicyFromRef{SkillPackRef: "local-policies", Path: "policies/x.md"}

	src := &StaticProfileSource{
		Profiles: map[string]*v1alpha1.AgentProfile{
			"ignored-policy-from": pIgnored,
			"skewed-brain":        pSkew,
			"matched-brain":       pMatch,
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
	pMatch.Spec.Brain.Image = e.cfg.BrainImage

	byName := map[string]ProfileInfo{}
	for _, info := range e.ListProfiles() {
		byName[info.Name] = info
	}

	ignoredWarnings := strings.Join(byName["ignored-policy-from"].Warnings, "; ")
	if !strings.Contains(ignoredWarnings, "policyFrom is ignored") || strings.Contains(ignoredWarnings, "not found") {
		t.Fatalf("ignored-policy-from warnings = %v", byName["ignored-policy-from"].Warnings)
	}

	skewWarnings := strings.Join(byName["skewed-brain"].Warnings, "; ")
	if !strings.Contains(skewWarnings, "Milestone 3+") {
		t.Fatalf("skewed-brain expected Milestone 3+ image skew warning, got %v", byName["skewed-brain"].Warnings)
	}

	if len(byName["matched-brain"].Warnings) != 0 {
		t.Fatalf("matched-brain unexpected warnings = %v", byName["matched-brain"].Warnings)
	}
}
