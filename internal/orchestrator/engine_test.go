package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/b0bby31/tars/internal/store"
)

type mockHandsProvider struct {
	mu            sync.Mutex
	claimReq      ClaimRequest
	claimErr      error
	sandboxID     string
	termCalls     int
	deletedClaims []string
}

func (m *mockHandsProvider) Claim(_ context.Context, req ClaimRequest) (*ClaimedHands, error) {
	m.mu.Lock()
	m.claimReq = req
	err := m.claimErr
	sandboxID := m.sandboxID
	m.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &ClaimedHands{
		SandboxID: sandboxID,
		Terminate: func(context.Context) error {
			m.mu.Lock()
			m.termCalls++
			m.mu.Unlock()
			return nil
		},
	}, nil
}

func (m *mockHandsProvider) DeleteClaim(_ context.Context, claimName, namespace string) error {
	m.mu.Lock()
	m.deletedClaims = append(m.deletedClaims, namespace+"/"+claimName)
	m.mu.Unlock()
	return nil
}

func (m *mockHandsProvider) hasDeletedClaim(ns, name string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	target := ns + "/" + name
	for _, c := range m.deletedClaims {
		if c == target {
			return true
		}
	}
	return false
}

func makeEngineTestConfig(t *testing.T) Config {
	t.Helper()
	policyPath := filepath.Join(t.TempDir(), "default.md")
	if err := os.WriteFile(policyPath, []byte("# Policy\nUse sandbox MCP only.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := defaultTestConfig()
	cfg.PolicyFile = policyPath
	cfg.PollIntervalSeconds = 0.05
	cfg.TaskTimeoutSeconds = 60
	cfg.SafetyTTLBufferSeconds = 120
	cfg.APIToken = "test-secret-token"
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
	t.Fatalf("expected delete action for %s/%s", resource, name)
}

func TestEngineAsyncHappyPathAndCleanup(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	taskID := "1122aabb"
	memStore := store.NewMemoryStore()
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
	engine := NewEngine(
		cfg,
		memStore,
		kube,
		hands,
		WithTaskIDGenerator(func() (string, error) { return taskID, nil }),
		WithPodLogReader(func(_ context.Context, _, _, container string) (string, error) {
			if container == "agy" {
				return `{"pr_number": 12, "summary": "Opened PR #12"}`, nil
			}
			return "", errors.New("missing")
		}),
	)

	ctx := context.Background()
	task, err := engine.SubmitTask(ctx, SubmitTaskRequest{
		Prompt:       "Add readiness probe",
		BranchPrefix: "chore",
	})
	if err != nil {
		t.Fatalf("SubmitTask failed: %v", err)
	}
	if task.Status != store.StatusQueued || task.BranchName != "chore/1122aabb" {
		t.Fatalf("unexpected submitted task: %+v", task)
	}

	// Simulate worker claiming Hands and launching Brain Job.
	engine.processQueuedTask(ctx, taskID)

	running, err := engine.GetTask(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if running.Status != store.StatusRunning || running.HandsSandboxID != "warm-pool-pod-xyz" {
		t.Fatalf("expected Running task, got %+v", running)
	}
	if createdJob == nil || createdCM == nil {
		t.Fatal("expected Brain Job and ConfigMap to be created")
	}
	if len(createdCM.OwnerReferences) != 1 || createdCM.OwnerReferences[0].Name != createdJob.Name {
		t.Fatalf("expected ConfigMap OwnerReference pointing to %q, got %+v", createdJob.Name, createdCM.OwnerReferences)
	}

	// Reconcile terminal pod.
	if err := engine.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce failed: %v", err)
	}

	done, err := engine.GetTask(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	if done.Status != store.StatusSucceeded {
		t.Fatalf("expected Succeeded, got %s", done.Status)
	}
	if done.LogsText == nil || !strings.Contains(*done.LogsText, "Opened PR #12") {
		t.Fatalf("expected archived logs, got %v", done.LogsText)
	}
	var resObj map[string]any
	if err := json.Unmarshal(done.ResultJSON, &resObj); err != nil || resObj["pr_number"] != float64(12) {
		t.Fatalf("expected parsed ResultJSON, got %s (err=%v)", done.ResultJSON, err)
	}

	assertDeletedResource(t, kube.Actions(), "jobs", "agy-brain-"+taskID)
	assertDeletedResource(t, kube.Actions(), "configmaps", "task-cfg-"+taskID)
	if !hands.hasDeletedClaim(cfg.SandboxNamespace, "agy-hands-"+taskID) {
		t.Fatalf("expected SandboxClaim deletion, got %v", hands.deletedClaims)
	}
}

func TestEngineRestartReattachesInFlightTask(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	taskID := "reattach1"
	memStore := store.NewMemoryStore()

	started := time.Now().UTC().Add(-10 * time.Second)
	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         taskID,
		Profile:        "default",
		Status:         store.StatusRunning,
		Prompt:         "Persist across restart",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		HandsClaimName: "agy-hands-" + taskID,
		HandsNamespace: cfg.SandboxNamespace,
		HandsSandboxID: "warm-pod-9",
		BrainJobName:   "agy-brain-" + taskID,
		CreatedAt:      started.Add(-2 * time.Second),
		StartedAt:      &started,
	}); err != nil {
		t.Fatal(err)
	}

	job := BuildBrainJob(cfg, taskID, "agy-brain-"+taskID, "task-cfg-"+taskID, "prompt", 300)
	pod := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-"+taskID+"-pod", taskID, corev1.PodSucceeded)
	kube := fake.NewSimpleClientset(job, pod)
	hands := &mockHandsProvider{}

	// Fresh Engine simulates orchestrator restart with zero in-memory task state.
	restartedEngine := NewEngine(
		cfg,
		memStore,
		kube,
		hands,
		WithPodLogReader(func(_ context.Context, _, _, container string) (string, error) {
			if container == "agy" {
				return "completed after restart", nil
			}
			return "", errors.New("not found")
		}),
	)

	if err := restartedEngine.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("ReconcileOnce failed: %v", err)
	}

	got, err := memStore.GetTask(context.Background(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != store.StatusSucceeded {
		t.Fatalf("expected Succeeded after restart re-attach, got %s", got.Status)
	}
	if got.LogsText == nil || *got.LogsText != "completed after restart" {
		t.Fatalf("expected archived logs, got %v", got.LogsText)
	}
	assertDeletedResource(t, kube.Actions(), "jobs", "agy-brain-"+taskID)
	assertDeletedResource(t, kube.Actions(), "configmaps", "task-cfg-"+taskID)
	if !hands.hasDeletedClaim(cfg.SandboxNamespace, "agy-hands-"+taskID) {
		t.Fatalf("expected SandboxClaim cleanup after restart, got %v", hands.deletedClaims)
	}
}

func TestEngineStartupRecoveryCleansUpClaimingHands(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	memStore := store.NewMemoryStore()
	started := time.Now().UTC()
	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         "crash01",
		Profile:        "default",
		Status:         store.StatusClaimingHands,
		Prompt:         "Interrupted during claim",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		HandsClaimName: "agy-hands-crash01",
		HandsNamespace: cfg.SandboxNamespace,
		CreatedAt:      started,
		StartedAt:      &started,
	}); err != nil {
		t.Fatal(err)
	}

	kube := fake.NewSimpleClientset()
	hands := &mockHandsProvider{}
	engine := NewEngine(cfg, memStore, kube, hands)
	engine.recoverOnStartup(context.Background())

	got, err := memStore.GetTask(context.Background(), "crash01")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != store.StatusFailed {
		t.Fatalf("expected Failed status after crash recovery, got %s", got.Status)
	}
	if !hands.hasDeletedClaim(cfg.SandboxNamespace, "agy-hands-crash01") {
		t.Fatalf("expected crashed claim deletion, got %v", hands.deletedClaims)
	}
}

func TestEngineReconcileTimeoutArchivesLogsAndCleansUp(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	taskID := "timed01"
	memStore := store.NewMemoryStore()
	now := time.Unix(2000, 0).UTC()
	started := now.Add(-120 * time.Second)

	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         taskID,
		Profile:        "default",
		Status:         store.StatusRunning,
		Prompt:         "Slow task",
		BranchPrefix:   "feat",
		TimeoutSeconds: 60,
		HandsClaimName: "agy-hands-" + taskID,
		HandsNamespace: cfg.SandboxNamespace,
		BrainJobName:   "agy-brain-" + taskID,
		CreatedAt:      started,
		StartedAt:      &started,
	}); err != nil {
		t.Fatal(err)
	}

	job := BuildBrainJob(cfg, taskID, "agy-brain-"+taskID, "task-cfg-"+taskID, "slow", 60)
	pod := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-"+taskID+"-pod", taskID, corev1.PodRunning)
	kube := fake.NewSimpleClientset(job, pod)
	hands := &mockHandsProvider{}

	engine := NewEngine(
		cfg,
		memStore,
		kube,
		hands,
		WithNow(func() time.Time { return now }),
		WithPodLogReader(func(_ context.Context, _, _, container string) (string, error) {
			if container == "agy" {
				return "partial output before timeout", nil
			}
			return "", errors.New("missing")
		}),
	)

	if err := engine.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}

	got, err := memStore.GetTask(context.Background(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != store.StatusTimedOut {
		t.Fatalf("expected TimedOut, got %s", got.Status)
	}
	if got.LogsText == nil || *got.LogsText != "partial output before timeout" {
		t.Fatalf("expected partial logs archived, got %v", got.LogsText)
	}
	assertDeletedResource(t, kube.Actions(), "jobs", "agy-brain-"+taskID)
	assertDeletedResource(t, kube.Actions(), "configmaps", "task-cfg-"+taskID)
	if !hands.hasDeletedClaim(cfg.SandboxNamespace, "agy-hands-"+taskID) {
		t.Fatalf("expected SandboxClaim cleanup on timeout")
	}
}

func TestEngineCancelTaskMidRunAndCascade(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	parentID := "parent1"
	childID := "child01"
	memStore := store.NewMemoryStore()
	now := time.Now().UTC()

	for _, task := range []*store.Task{
		{
			TaskID:         parentID,
			Profile:        "orchestrator",
			Status:         store.StatusRunning,
			Prompt:         "Parent",
			BranchPrefix:   "feat",
			TimeoutSeconds: 300,
			HandsClaimName: "agy-hands-" + parentID,
			HandsNamespace: cfg.SandboxNamespace,
			BrainJobName:   "agy-brain-" + parentID,
			CreatedAt:      now,
			StartedAt:      &now,
		},
		{
			TaskID:         childID,
			ParentTaskID:   &parentID,
			Depth:          1,
			Profile:        "default",
			Status:         store.StatusRunning,
			Prompt:         "Child",
			BranchPrefix:   "feat",
			TimeoutSeconds: 300,
			HandsClaimName: "agy-hands-" + childID,
			HandsNamespace: cfg.SandboxNamespace,
			BrainJobName:   "agy-brain-" + childID,
			CreatedAt:      now,
			StartedAt:      &now,
		},
	} {
		if err := memStore.CreateTask(context.Background(), task); err != nil {
			t.Fatal(err)
		}
	}

	kube := fake.NewSimpleClientset()
	hands := &mockHandsProvider{}
	engine := NewEngine(cfg, memStore, kube, hands)

	cancelled, err := engine.CancelTask(context.Background(), parentID)
	if err != nil {
		t.Fatalf("CancelTask failed: %v", err)
	}
	if cancelled.Status != store.StatusCancelled {
		t.Fatalf("expected parent Cancelled, got %s", cancelled.Status)
	}

	child, err := memStore.GetTask(context.Background(), childID)
	if err != nil {
		t.Fatal(err)
	}
	if child.Status != store.StatusCancelled {
		t.Fatalf("expected child cascade-cancelled, got %s", child.Status)
	}

	if !hands.hasDeletedClaim(cfg.SandboxNamespace, "agy-hands-"+parentID) ||
		!hands.hasDeletedClaim(cfg.SandboxNamespace, "agy-hands-"+childID) {
		t.Fatalf("expected both claims deleted, got %v", hands.deletedClaims)
	}

	// Repeat cancel must be idempotent.
	again, err := engine.CancelTask(context.Background(), parentID)
	if err != nil || again.Status != store.StatusCancelled {
		t.Fatalf("expected idempotent cancel, got task=%+v err=%v", again, err)
	}
}

func TestEngineReconcileMissingJobMarksFailed(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	taskID := "missingjob"
	memStore := store.NewMemoryStore()
	now := time.Now().UTC()

	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         taskID,
		Profile:        "default",
		Status:         store.StatusRunning,
		Prompt:         "Disappeared job",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		HandsClaimName: "agy-hands-" + taskID,
		HandsNamespace: cfg.SandboxNamespace,
		BrainJobName:   "agy-brain-" + taskID,
		CreatedAt:      now,
		StartedAt:      &now,
	}); err != nil {
		t.Fatal(err)
	}

	kube := fake.NewSimpleClientset()
	hands := &mockHandsProvider{}
	engine := NewEngine(cfg, memStore, kube, hands)

	if err := engine.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}

	got, err := memStore.GetTask(context.Background(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != store.StatusFailed || !strings.Contains(got.ErrorMessage, "missing") {
		t.Fatalf("expected Failed for missing job, got %+v", got)
	}
	if !hands.hasDeletedClaim(cfg.SandboxNamespace, "agy-hands-"+taskID) {
		t.Fatalf("expected SandboxClaim cleanup when job missing")
	}
}
