package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/b0bby31/tars/pkg/contract"
)

type mockHandsProvider struct {
	claimReq  ClaimRequest
	claimErr  error
	sandboxID string
	termCalls int
}

func (m *mockHandsProvider) Claim(_ context.Context, req ClaimRequest) (*ClaimedHands, error) {
	m.claimReq = req
	if m.claimErr != nil {
		return nil, m.claimErr
	}
	return &ClaimedHands{
		SandboxID: m.sandboxID,
		Terminate: func(context.Context) error {
			m.termCalls++
			return nil
		},
	}, nil
}

func makeRunnerTestConfig(t *testing.T) Config {
	t.Helper()
	policyPath := filepath.Join(t.TempDir(), "default.md")
	if err := os.WriteFile(policyPath, []byte("# Policy\nUse sandbox MCP only.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := defaultTestConfig()
	cfg.PolicyFile = policyPath
	cfg.PollIntervalSeconds = 0.01
	cfg.TaskTimeoutSeconds = 60
	cfg.SafetyTTLBufferSeconds = 120
	return cfg
}

func makeBrainPod(ns, name, taskID string, phase corev1.PodPhase) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels: map[string]string{
				"task-id": taskID,
				"role":    "brain",
			},
		},
		Status: corev1.PodStatus{
			Phase: phase,
		},
	}
}

func TestRunTaskHappyPathUsesHandsSandboxIDAndCleansUp(t *testing.T) {
	cfg := makeRunnerTestConfig(t)
	taskID := "1122aabb"
	pod := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-pod-1", taskID, corev1.PodSucceeded)
	kube := fake.NewSimpleClientset(pod)

	var createdJob *batchv1.Job
	var createdCM *corev1.ConfigMap
	kube.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		job := ca.GetObject().(*batchv1.Job).DeepCopy()
		job.UID = types.UID("job-uid-1122aabb")
		createdJob = job
		return false, nil, nil
	})
	kube.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		createdCM = ca.GetObject().(*corev1.ConfigMap).DeepCopy()
		return false, nil, nil
	})

	hands := &mockHandsProvider{sandboxID: "warm-pool-pod-xyz"}
	runner := NewRunner(
		cfg,
		kube,
		hands,
		WithTaskIDGenerator(func() (string, error) { return taskID, nil }),
		WithPodLogReader(func(_ context.Context, _, _, container string) (string, error) {
			if container == "agy" {
				return "PR opened successfully", nil
			}
			return "", errors.New("not found")
		}),
		WithSleep(func(context.Context, time.Duration) error { return nil }),
	)

	res, err := runner.RunTask(context.Background(), "Add readiness probe", "chore", nil)
	if err != nil {
		t.Fatalf("RunTask failed: %v", err)
	}

	if res.Phase != "Succeeded" || res.Logs != "PR opened successfully" || res.HandsSandboxID != "warm-pool-pod-xyz" {
		t.Fatalf("unexpected TaskResult: %+v", res)
	}
	if res.BrainJobName != "agy-brain-"+taskID {
		t.Fatalf("BrainJobName = %q", res.BrainJobName)
	}

	// Verify WarmPool claim included safety TTL (60s + 120s = 180s).
	if hands.claimReq.Warmpool != cfg.SandboxWarmpool || hands.claimReq.Namespace != cfg.SandboxNamespace {
		t.Fatalf("unexpected claim request: %+v", hands.claimReq)
	}
	if hands.claimReq.ShutdownAfter != 180*time.Second {
		t.Fatalf("ShutdownAfter = %s, want 180s", hands.claimReq.ShutdownAfter)
	}

	// Verify Job & ownerReferenced ConfigMap.
	if createdJob == nil || createdCM == nil {
		t.Fatal("expected both Job and ConfigMap to be created")
	}
	var mcpCfg contract.MCPConfig
	if err := json.Unmarshal([]byte(createdCM.Data["mcp_config.json"]), &mcpCfg); err != nil {
		t.Fatal(err)
	}
	if mcpCfg.MCPServers["sandbox"].Headers["X-Sandbox-ID"] != "warm-pool-pod-xyz" {
		t.Fatalf("unexpected X-Sandbox-ID: %+v", mcpCfg)
	}
	if createdCM.Data["GEMINI.md"] != "# Policy\nUse sandbox MCP only.\n" {
		t.Fatalf("unexpected GEMINI.md: %q", createdCM.Data["GEMINI.md"])
	}
	if len(createdCM.OwnerReferences) != 1 || createdCM.OwnerReferences[0].Name != createdJob.Name {
		t.Fatalf("expected ConfigMap OwnerReference pointing to Job %q, got %+v", createdJob.Name, createdCM.OwnerReferences)
	}

	// Verify cleanup deleted Job, ConfigMap, and terminated Hands claim.
	assertDeletedResource(t, kube.Actions(), "jobs", "agy-brain-"+taskID)
	assertDeletedResource(t, kube.Actions(), "configmaps", "task-cfg-"+taskID)
	if hands.termCalls != 1 {
		t.Fatalf("hands.Terminate calls = %d, want 1", hands.termCalls)
	}
}

func TestRunTaskFailedPodReadsAgyLogs(t *testing.T) {
	cfg := makeRunnerTestConfig(t)
	taskID := "deadbeef"
	pod := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-pod-2", taskID, corev1.PodFailed)
	kube := fake.NewSimpleClientset(pod)
	hands := &mockHandsProvider{sandboxID: "hands-2"}

	runner := NewRunner(
		cfg,
		kube,
		hands,
		WithTaskIDGenerator(func() (string, error) { return taskID, nil }),
		WithPodLogReader(func(_ context.Context, _, _, container string) (string, error) {
			if container == "agy" {
				return "agy exited with error", nil
			}
			return "", errors.New("missing")
		}),
		WithSleep(func(context.Context, time.Duration) error { return nil }),
	)

	res, err := runner.RunTask(context.Background(), "Fix deployment", "", nil)
	if err != nil {
		t.Fatalf("RunTask failed: %v", err)
	}
	if res.Phase != "Failed" || res.Logs != "agy exited with error" {
		t.Fatalf("unexpected TaskResult: %+v", res)
	}
	if hands.termCalls != 1 {
		t.Fatalf("expected hands.Terminate once, got %d", hands.termCalls)
	}
}

func TestRunTaskFailedInitContainerFallsBackToSeedHomeLogs(t *testing.T) {
	cfg := makeRunnerTestConfig(t)
	taskID := "cafebabe"
	pod := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-pod-3", taskID, corev1.PodFailed)
	kube := fake.NewSimpleClientset(pod)
	hands := &mockHandsProvider{sandboxID: "hands-3"}

	runner := NewRunner(
		cfg,
		kube,
		hands,
		WithTaskIDGenerator(func() (string, error) { return taskID, nil }),
		WithPodLogReader(func(_ context.Context, _, _, container string) (string, error) {
			if container == "agy" {
				return "", apierrors.NewBadRequest("container agy not started")
			}
			if container == "seed-home" {
				return "tar: invalid archive", nil
			}
			return "", errors.New("unknown")
		}),
		WithSleep(func(context.Context, time.Duration) error { return nil }),
	)

	res, err := runner.RunTask(context.Background(), "Fix deployment", "", nil)
	if err != nil {
		t.Fatalf("RunTask failed: %v", err)
	}
	if res.Phase != "Failed" || !strings.Contains(res.Logs, "[seed-home logs]") || !strings.Contains(res.Logs, "tar: invalid archive") {
		t.Fatalf("unexpected fallback result: %+v", res)
	}
	if hands.termCalls != 1 {
		t.Fatalf("expected hands.Terminate once, got %d", hands.termCalls)
	}
}

func TestRunTaskTimeoutRaisesAndCleansUp(t *testing.T) {
	cfg := makeRunnerTestConfig(t)
	taskID := "12345678"
	kube := fake.NewSimpleClientset()
	hands := &mockHandsProvider{sandboxID: "hands-4"}

	baseTime := time.Unix(1000, 0)
	ticks := []time.Time{
		baseTime,
		baseTime,
		baseTime.Add(100 * time.Second),
	}
	tickIdx := 0

	runner := NewRunner(
		cfg,
		kube,
		hands,
		WithTaskIDGenerator(func() (string, error) { return taskID, nil }),
		WithNow(func() time.Time {
			if tickIdx >= len(ticks) {
				return ticks[len(ticks)-1]
			}
			v := ticks[tickIdx]
			tickIdx++
			return v
		}),
		WithSleep(func(context.Context, time.Duration) error { return nil }),
	)

	to := 30
	_, err := runner.RunTask(context.Background(), "Long task", "feat", &to)
	if !errors.Is(err, ErrTaskTimeout) {
		t.Fatalf("expected ErrTaskTimeout, got %v", err)
	}

	assertDeletedResource(t, kube.Actions(), "jobs", "agy-brain-"+taskID)
	assertDeletedResource(t, kube.Actions(), "configmaps", "task-cfg-"+taskID)
	if hands.termCalls != 1 {
		t.Fatalf("expected hands.Terminate once, got %d", hands.termCalls)
	}
}

func TestRunTaskCleansUpWhenCreateJobFails(t *testing.T) {
	cfg := makeRunnerTestConfig(t)
	taskID := "abcd1234"
	kube := fake.NewSimpleClientset()
	kube.PrependReactor("create", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "batch", Resource: "jobs"}, "agy-brain-"+taskID, errors.New("forbidden"))
	})
	hands := &mockHandsProvider{sandboxID: "hands-5"}

	runner := NewRunner(
		cfg,
		kube,
		hands,
		WithTaskIDGenerator(func() (string, error) { return taskID, nil }),
	)

	_, err := runner.RunTask(context.Background(), "Fail Job creation", "feat", nil)
	if err == nil {
		t.Fatal("expected error when job creation is forbidden")
	}

	assertDeletedResource(t, kube.Actions(), "jobs", "agy-brain-"+taskID)
	assertDeletedResource(t, kube.Actions(), "configmaps", "task-cfg-"+taskID)
	if hands.termCalls != 1 {
		t.Fatalf("expected hands.Terminate once, got %d", hands.termCalls)
	}
}

func TestCleanupIgnores404NotFound(t *testing.T) {
	cfg := makeRunnerTestConfig(t)
	kube := fake.NewSimpleClientset()
	runner := NewRunner(cfg, kube, &mockHandsProvider{})

	// Must not panic or return errors when resources are absent.
	runner.CleanupBrainResources(context.Background(), "deadbeef")
}

func assertDeletedResource(t *testing.T, actions []k8stesting.Action, resource, name string) {
	t.Helper()
	for _, a := range actions {
		if a.GetVerb() == "delete" && a.GetResource().Resource == resource {
			da := a.(k8stesting.DeleteAction)
			if da.GetName() == name {
				return
			}
		}
	}
	t.Fatalf("expected delete action for %s/%s in %+v", resource, name, actions)
}
