package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

	store "github.com/b0bby31/tars/internal/taskstore"
)

type mockHandsProvider struct {
	mu            sync.Mutex
	claimReq      ClaimRequest
	claimErr      error
	deleteErr     error
	sandboxID     string
	readOnly      bool
	termCalls     int
	deletedClaims []string
}

func (m *mockHandsProvider) Claim(_ context.Context, req ClaimRequest) (*ClaimedHands, error) {
	m.mu.Lock()
	m.claimReq = req
	err := m.claimErr
	sandboxID := m.sandboxID
	readOnly := m.readOnly
	m.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &ClaimedHands{
		SandboxID: sandboxID,
		ReadOnly:  readOnly,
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
	defer m.mu.Unlock()
	if m.deleteErr != nil {
		return m.deleteErr
	}
	m.deletedClaims = append(m.deletedClaims, namespace+"/"+claimName)
	return nil
}

func (m *mockHandsProvider) setDeleteErr(err error) {
	m.mu.Lock()
	m.deleteErr = err
	m.mu.Unlock()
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
		RunningAt:      &started,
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

func TestEngineReconcileTimeoutUsesRunningAtAndArchivesLogs(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	taskID := "timed01"
	memStore := store.NewMemoryStore()
	now := time.Unix(2000, 0).UTC()
	// StartedAt (claim start) was 120s ago (> 60s timeout), while RunningAt (Brain start)
	// was only 10s ago — must NOT time out prematurely.
	started := now.Add(-120 * time.Second)
	runningAt := now.Add(-10 * time.Second)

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
		RunningAt:      &runningAt,
	}); err != nil {
		t.Fatal(err)
	}

	job := BuildBrainJob(cfg, taskID, "agy-brain-"+taskID, "task-cfg-"+taskID, "slow", 60)
	pod := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-"+taskID+"-pod", taskID, corev1.PodRunning)
	kube := fake.NewSimpleClientset(job, pod)
	hands := &mockHandsProvider{}

	curNow := now
	engine := NewEngine(
		cfg,
		memStore,
		kube,
		hands,
		WithNow(func() time.Time { return curNow }),
		WithPodLogReader(func(_ context.Context, _, _, container string) (string, error) {
			if container == "agy" {
				return "partial output before timeout", nil
			}
			return "", errors.New("missing")
		}),
	)

	// First pass at runningAt+10s: must still be Running.
	if err := engine.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	stillRunning, err := memStore.GetTask(context.Background(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	if stillRunning.Status != store.StatusRunning {
		t.Fatalf("expected task to remain Running before RunningAt+timeout, got %s", stillRunning.Status)
	}

	// Advance clock past RunningAt + 60s: now it must time out.
	curNow = runningAt.Add(61 * time.Second)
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

func TestEngineReconcileRecoversOrphanedClaimingHandsAndChecksConfigMap(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	memStore := store.NewMemoryStore()
	now := time.Now().UTC()

	// Case A: Job + ConfigMap both exist -> promote to Running preserving HandsSandboxID.
	idOK := "recovok1"
	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         idOK,
		Profile:        "default",
		Status:         store.StatusClaimingHands,
		Prompt:         "Complete provisioning",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		HandsClaimName: "agy-hands-" + idOK,
		HandsNamespace: cfg.SandboxNamespace,
		HandsSandboxID: "warm-pod-77",
		CreatedAt:      now,
		StartedAt:      &now,
	}); err != nil {
		t.Fatal(err)
	}

	// Case B: Job exists WITHOUT ConfigMap -> clean up and fail.
	idBad := "recovbad"
	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         idBad,
		Profile:        "default",
		Status:         store.StatusClaimingHands,
		Prompt:         "Missing configmap",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		HandsClaimName: "agy-hands-" + idBad,
		HandsNamespace: cfg.SandboxNamespace,
		HandsSandboxID: "warm-pod-88",
		CreatedAt:      now,
		StartedAt:      &now,
	}); err != nil {
		t.Fatal(err)
	}

	jobOK := BuildBrainJob(cfg, idOK, "agy-brain-"+idOK, "task-cfg-"+idOK, "ok", 300)
	cmOK, err := BuildTaskConfigMap("task-cfg-"+idOK, cfg.OrchestratorNamespace, idOK, BuildMCPConfig(cfg.SandboxRouterURL, "warm-pod-77", cfg.SandboxNamespace, 8000, "/mcp"), "policy", jobOK)
	if err != nil {
		t.Fatal(err)
	}
	jobBad := BuildBrainJob(cfg, idBad, "agy-brain-"+idBad, "task-cfg-"+idBad, "bad", 300)

	kube := fake.NewSimpleClientset(jobOK, cmOK, jobBad)
	hands := &mockHandsProvider{}
	engine := NewEngine(cfg, memStore, kube, hands)

	if err := engine.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}

	gotOK, err := memStore.GetTask(context.Background(), idOK)
	if err != nil {
		t.Fatal(err)
	}
	if gotOK.Status != store.StatusRunning || gotOK.HandsSandboxID != "warm-pod-77" || gotOK.RunningAt == nil {
		t.Fatalf("expected promoted Running task with preserved sandbox ID, got %+v", gotOK)
	}

	gotBad, err := memStore.GetTask(context.Background(), idBad)
	if err != nil {
		t.Fatal(err)
	}
	if gotBad.Status != store.StatusFailed {
		t.Fatalf("expected Failed when ConfigMap missing, got %+v", gotBad)
	}
	assertDeletedResource(t, kube.Actions(), "jobs", "agy-brain-"+idBad)
	if !hands.hasDeletedClaim(cfg.SandboxNamespace, "agy-hands-"+idBad) {
		t.Fatalf("expected Hands claim cleanup for incomplete ClaimingHands task")
	}
}

func TestEngineSanitizesNulBytesAndInvalidUTF8Logs(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	taskID := "sanitize1"
	memStore := store.NewMemoryStore()
	now := time.Now().UTC()

	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         taskID,
		Profile:        "default",
		Status:         store.StatusRunning,
		Prompt:         "Emit weird bytes",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		HandsClaimName: "agy-hands-" + taskID,
		HandsNamespace: cfg.SandboxNamespace,
		BrainJobName:   "agy-brain-" + taskID,
		CreatedAt:      now,
		StartedAt:      &now,
		RunningAt:      &now,
	}); err != nil {
		t.Fatal(err)
	}

	job := BuildBrainJob(cfg, taskID, "agy-brain-"+taskID, "task-cfg-"+taskID, "p", 300)
	pod := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-"+taskID+"-pod", taskID, corev1.PodSucceeded)
	kube := fake.NewSimpleClientset(job, pod)
	hands := &mockHandsProvider{}
	engine := NewEngine(
		cfg,
		memStore,
		kube,
		hands,
		WithPodLogReader(func(context.Context, string, string, string) (string, error) {
			return "hello\x00world\xffend", nil
		}),
	)

	if err := engine.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}

	got, err := memStore.GetTask(context.Background(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != store.StatusSucceeded {
		t.Fatalf("expected Succeeded, got %s", got.Status)
	}
	if got.LogsText == nil || *got.LogsText != "helloworld\uFFFDend" {
		t.Fatalf("expected sanitized logs, got %v", got.LogsText)
	}
}

func TestEngineCancelTaskSameLockStripeNoDeadlock(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	memStore := store.NewMemoryStore()
	kube := fake.NewSimpleClientset()
	hands := &mockHandsProvider{}
	engine := NewEngine(cfg, memStore, kube, hands)

	parentID := "parent-stripe"
	parentLock := engine.taskLock(parentID)
	var childID string
	for i := 0; i < 10000; i++ {
		cand := fmt.Sprintf("child-%d", i)
		if engine.taskLock(cand) == parentLock {
			childID = cand
			break
		}
	}
	if childID == "" {
		t.Fatal("failed to find colliding stripe ID")
	}

	now := time.Now().UTC()
	for _, task := range []*store.Task{
		{
			TaskID:         parentID,
			Profile:        "default",
			Status:         store.StatusRunning,
			Prompt:         "Parent",
			BranchPrefix:   "feat",
			TimeoutSeconds: 300,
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
			CreatedAt:      now,
			StartedAt:      &now,
		},
	} {
		if err := memStore.CreateTask(context.Background(), task); err != nil {
			t.Fatal(err)
		}
	}

	done := make(chan error, 1)
	go func() {
		_, err := engine.CancelTask(context.Background(), parentID)
		done <- err
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("CancelTask failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("CancelTask deadlocked across colliding lock stripes")
	}

	engine.waitForCascades()

	child, err := memStore.GetTask(context.Background(), childID)
	if err != nil || child.Status != store.StatusCancelled {
		t.Fatalf("expected child Cancelled, got %+v err=%v", child, err)
	}
}

type failingFirstJSONBStore struct {
	*store.MemoryStore
	calls int
}

func (f *failingFirstJSONBStore) MarkTerminal(
	ctx context.Context,
	taskID string,
	status store.TaskStatus,
	finishedAt time.Time,
	errMsg string,
	resultJSON json.RawMessage,
	logsText *string,
) (bool, error) {
	f.calls++
	if f.calls == 1 && (len(resultJSON) > 0 || logsText != nil) {
		return false, errors.New("ERROR: unsupported Unicode escape sequence (SQLSTATE 22P05)")
	}
	return f.MemoryStore.MarkTerminal(ctx, taskID, status, finishedAt, errMsg, resultJSON, logsText)
}

func TestEngineReconcileReenqueuesOrphanedQueuedTask(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	memStore := store.NewMemoryStore()
	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         "queued01",
		Profile:        "default",
		Status:         store.StatusQueued,
		Prompt:         "Orphaned queued task",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		CreatedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(), &mockHandsProvider{})
	if err := engine.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Second pass must not duplicate entry while already queued.
	if err := engine.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(engine.queueCh) != 1 {
		t.Fatalf("expected 1 enqueued task in queueCh, got %d", len(engine.queueCh))
	}
	gotID := <-engine.queueCh
	if gotID != "queued01" {
		t.Fatalf("got queued ID %q, want queued01", gotID)
	}
}

func TestExtractResultJSONAndFallbackClearsJSONB(t *testing.T) {
	if got := extractResultJSON(`{"a":"\u0000"}`); got != nil {
		t.Fatalf("expected nil for \\u0000 JSON, got %s", got)
	}
	if got := extractResultJSON(`{"a":"\ud800"}`); got != nil {
		t.Fatalf("expected nil for unpaired surrogate JSON, got %s", got)
	}
	if got := extractResultJSON(`{"a":"\\u0000","emoji":"\ud83d\ude00"}`); got == nil {
		t.Fatal("expected valid escaped JSON and surrogate pair to be accepted")
	}

	cfg := makeEngineTestConfig(t)
	taskID := "jsonbfail"
	backing := store.NewMemoryStore()
	wrapped := &failingFirstJSONBStore{MemoryStore: backing}
	now := time.Now().UTC()

	if err := wrapped.CreateTask(context.Background(), &store.Task{
		TaskID:         taskID,
		Profile:        "default",
		Status:         store.StatusRunning,
		Prompt:         "Bad JSONB",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		HandsClaimName: "agy-hands-" + taskID,
		HandsNamespace: cfg.SandboxNamespace,
		BrainJobName:   "agy-brain-" + taskID,
		CreatedAt:      now,
		StartedAt:      &now,
		RunningAt:      &now,
	}); err != nil {
		t.Fatal(err)
	}

	job := BuildBrainJob(cfg, taskID, "agy-brain-"+taskID, "task-cfg-"+taskID, "p", 300)
	pod := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-"+taskID+"-pod", taskID, corev1.PodSucceeded)
	kube := fake.NewSimpleClientset(job, pod)
	hands := &mockHandsProvider{}
	engine := NewEngine(
		cfg,
		wrapped,
		kube,
		hands,
		WithPodLogReader(func(context.Context, string, string, string) (string, error) {
			return `{"ok":true}`, nil
		}),
	)

	if err := engine.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}

	got, err := backing.GetTask(context.Background(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != store.StatusSucceeded || got.ResultJSON != nil || got.LogsText != nil {
		t.Fatalf("expected Succeeded with nil ResultJSON and nil LogsText on fallback, got %+v", got)
	}
	if !hands.hasDeletedClaim(cfg.SandboxNamespace, "agy-hands-"+taskID) {
		t.Fatal("expected cleanup to run after fallback persistence")
	}
}

func TestEngineRetriesFailedCleanupAndSweepsTerminalJobs(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	memStore := store.NewMemoryStore()
	now := time.Now().UTC()

	// Task 1: finishes Running while DeleteClaim transiently fails -> retried on next ReconcileOnce.
	taskID := "retryclean1"
	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         taskID,
		Profile:        "default",
		Status:         store.StatusRunning,
		Prompt:         "Retry cleanup",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		HandsClaimName: "agy-hands-" + taskID,
		HandsNamespace: cfg.SandboxNamespace,
		BrainJobName:   "agy-brain-" + taskID,
		CreatedAt:      now,
		StartedAt:      &now,
		RunningAt:      &now,
	}); err != nil {
		t.Fatal(err)
	}

	// Task 2: already terminal in store, but its managed Job still lingers in K8s.
	sweptID := "swept01"
	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         sweptID,
		Profile:        "default",
		Status:         store.StatusCancelled,
		Prompt:         "Leftover job",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		HandsClaimName: "agy-hands-" + sweptID,
		HandsNamespace: cfg.SandboxNamespace,
		BrainJobName:   "agy-brain-" + sweptID,
		CreatedAt:      now,
		FinishedAt:     &now,
	}); err != nil {
		t.Fatal(err)
	}

	job1 := BuildBrainJob(cfg, taskID, "agy-brain-"+taskID, "task-cfg-"+taskID, "p", 300)
	pod1 := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-"+taskID+"-pod", taskID, corev1.PodSucceeded)
	job2 := BuildBrainJob(cfg, sweptID, "agy-brain-"+sweptID, "task-cfg-"+sweptID, "p", 300)
	kube := fake.NewSimpleClientset(job1, pod1, job2)

	hands := &mockHandsProvider{}
	hands.setDeleteErr(errors.New("temporary apiserver error"))
	engine := NewEngine(cfg, memStore, kube, hands, WithPodLogReader(func(context.Context, string, string, string) (string, error) {
		return "done", nil
	}))

	if err := engine.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(engine.listPendingCleanup()) != 2 {
		t.Fatalf("expected 2 pending cleanup tasks, got %d", len(engine.listPendingCleanup()))
	}

	// Clear error and run next reconcile pass -> both should clean up and clear.
	hands.setDeleteErr(nil)
	if err := engine.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(engine.listPendingCleanup()) != 0 {
		t.Fatalf("expected 0 pending cleanup tasks after retry, got %d", len(engine.listPendingCleanup()))
	}
	if !hands.hasDeletedClaim(cfg.SandboxNamespace, "agy-hands-"+taskID) ||
		!hands.hasDeletedClaim(cfg.SandboxNamespace, "agy-hands-"+sweptID) {
		t.Fatalf("expected both claims deleted, got %v", hands.deletedClaims)
	}
	assertDeletedResource(t, kube.Actions(), "jobs", "agy-brain-"+sweptID)
}

func TestEngineQueueFullRecordsFailedMetricAnd64BitID(t *testing.T) {
	id, err := randomTaskID()
	if err != nil || len(id) != 16 {
		t.Fatalf("expected 16-hex-char (64-bit) task ID, got %q (err=%v)", id, err)
	}

	cfg := makeEngineTestConfig(t)
	memStore := store.NewMemoryStore()
	engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(), &mockHandsProvider{})

	// Fill queueCh completely.
	for i := 0; i < cap(engine.queueCh); i++ {
		engine.queueCh <- fmt.Sprintf("fill-%d", i)
	}

	_, submitErr := engine.SubmitTask(context.Background(), SubmitTaskRequest{
		Prompt:       "Overflow task",
		BranchPrefix: "feat",
	})
	if submitErr == nil || !strings.Contains(submitErr.Error(), "full") {
		t.Fatalf("expected queue full error, got %v", submitErr)
	}

	// Drain metrics scrape to confirm Failed counter was incremented.
	mfs, err := engine.Metrics().registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var foundFailed bool
	for _, mf := range mfs {
		if mf.GetName() != "tars_tasks_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "status" && lp.GetValue() == string(store.StatusFailed) && m.GetCounter().GetValue() == 1 {
					foundFailed = true
				}
			}
		}
	}
	if !foundFailed {
		t.Fatal("expected tars_tasks_total{status=Failed} == 1 when queue is full")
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

	engine.waitForCascades()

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
	engine.waitForCascades()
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

func TestEngineReconcilePodFailedAfterDeadlineIsTimedOut(t *testing.T) {
	for _, tc := range []struct {
		name       string
		runningAgo time.Duration
		want       store.TaskStatus
	}{
		// The harness enforces AGY_PRINT_TIMEOUT itself and exits non-zero before
		// activeDeadlineSeconds (timeout + buffer) marks the Job DeadlineExceeded.
		{name: "past deadline", runningAgo: 61 * time.Second, want: store.StatusTimedOut},
		{name: "before deadline", runningAgo: 10 * time.Second, want: store.StatusFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := makeEngineTestConfig(t)
			taskID := "podfail1"
			memStore := store.NewMemoryStore()
			now := time.Unix(5000, 0).UTC()
			runningAt := now.Add(-tc.runningAgo)
			if err := memStore.CreateTask(context.Background(), &store.Task{
				TaskID:         taskID,
				Profile:        "default",
				Status:         store.StatusRunning,
				Prompt:         "p",
				BranchPrefix:   "feat",
				TimeoutSeconds: 60,
				HandsClaimName: "agy-hands-" + taskID,
				HandsNamespace: cfg.SandboxNamespace,
				BrainJobName:   "agy-brain-" + taskID,
				CreatedAt:      runningAt,
				StartedAt:      &runningAt,
				RunningAt:      &runningAt,
			}); err != nil {
				t.Fatal(err)
			}
			job := BuildBrainJob(cfg, taskID, "agy-brain-"+taskID, "task-cfg-"+taskID, "p", 60)
			pod := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-"+taskID+"-pod", taskID, corev1.PodFailed)
			engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(job, pod), &mockHandsProvider{},
				WithNow(func() time.Time { return now }),
				WithPodLogReader(func(context.Context, string, string, string) (string, error) {
					return "print timeout exceeded", nil
				}),
			)

			if err := engine.ReconcileOnce(context.Background()); err != nil {
				t.Fatal(err)
			}
			got, err := memStore.GetTask(context.Background(), taskID)
			if err != nil {
				t.Fatal(err)
			}
			if got.Status != tc.want {
				t.Fatalf("status = %s (%q), want %s", got.Status, got.ErrorMessage, tc.want)
			}
		})
	}
}

// waitForStatus polls the store until taskID reaches want or the timeout elapses.
func waitForStatus(t *testing.T, s store.TaskStore, taskID string, want store.TaskStatus) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got, err := s.GetTask(context.Background(), taskID)
		if err == nil && got.Status == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("task %s did not reach %s (last: %+v, err: %v)", taskID, want, got, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestEngineAdmissionCapsRunningTasks(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	cfg.MaxConcurrentTasks = 1
	memStore := store.NewMemoryStore()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	now := time.Now().UTC()
	for _, task := range []*store.Task{
		{TaskID: "running1", Status: store.StatusRunning, RunningAt: &now},
		{TaskID: "queued01", Status: store.StatusQueued},
	} {
		task.Profile, task.Prompt, task.BranchPrefix, task.TimeoutSeconds, task.CreatedAt = "default", "p", "feat", 60, now
		if err := memStore.CreateTask(ctx, task); err != nil {
			t.Fatal(err)
		}
	}

	hands := &mockHandsProvider{sandboxID: "sb-1"}
	runningJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "agy-brain-running1",
			Namespace: cfg.OrchestratorNamespace,
			Labels: map[string]string{
				"task-id":                      "running1",
				"role":                         "brain",
				"app.kubernetes.io/managed-by": ManagedByLabel,
			},
		},
	}
	engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(runningJob), hands)

	done := make(chan struct{})
	go func() {
		defer close(done)
		engine.Start(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	// The only slot is held by running1, so queued01 must wait without claiming Hands.
	time.Sleep(3 * engine.pollInterval())
	if got, _ := memStore.GetTask(ctx, "queued01"); got.Status != store.StatusQueued {
		t.Fatalf("queued01 admitted while at capacity: %s", got.Status)
	}
	hands.mu.Lock()
	claimed := hands.claimReq.ClaimName
	hands.mu.Unlock()
	if claimed != "" {
		t.Fatalf("Hands claimed while at capacity: %q", claimed)
	}

	if _, err := memStore.MarkTerminal(ctx, "running1", store.StatusSucceeded, now, "", nil, nil); err != nil {
		t.Fatal(err)
	}
	engine.triggerReconcile()
	waitForStatus(t, memStore, "queued01", store.StatusRunning)
}

func TestEngineAdmissionReleasesWorkerWhenCancelledWhileWaiting(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	cfg.MaxConcurrentTasks = 1
	memStore := store.NewMemoryStore()
	ctx := context.Background()

	now := time.Now().UTC()
	for _, task := range []*store.Task{
		{TaskID: "running2", Status: store.StatusRunning, RunningAt: &now},
		{TaskID: "queued02", Status: store.StatusQueued},
	} {
		task.Profile, task.Prompt, task.BranchPrefix, task.TimeoutSeconds, task.CreatedAt = "default", "p", "feat", 60, now
		if err := memStore.CreateTask(ctx, task); err != nil {
			t.Fatal(err)
		}
	}
	engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(), &mockHandsProvider{})

	done := make(chan struct{})
	go func() {
		defer close(done)
		engine.processQueuedTask(ctx, "queued02")
	}()
	time.Sleep(2 * engine.pollInterval())

	if _, err := engine.CancelTask(ctx, "queued02"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker still waiting for capacity after its task was cancelled")
	}
	waitForStatus(t, memStore, "queued02", store.StatusCancelled)
}

func TestEngineRunningAtPrecedesBrainJobCreation(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	memStore := store.NewMemoryStore()
	kube := fake.NewSimpleClientset()

	// Every clock read advances one second, so any read after Jobs.Create is
	// strictly later than the time observed at creation.
	var mu sync.Mutex
	clock := time.Unix(10_000, 0).UTC()
	now := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		clock = clock.Add(time.Second)
		return clock
	}
	var jobCreatedAt time.Time
	kube.PrependReactor("create", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		jobCreatedAt = now()
		return false, nil, nil
	})

	engine := NewEngine(cfg, memStore, kube, &mockHandsProvider{sandboxID: "sb"},
		WithNow(now), WithTaskIDGenerator(func() (string, error) { return "runat001", nil }))
	ctx := context.Background()
	if _, err := engine.SubmitTask(ctx, SubmitTaskRequest{Prompt: "p", BranchPrefix: "feat"}); err != nil {
		t.Fatal(err)
	}
	engine.processQueuedTask(ctx, "runat001")

	task, err := memStore.GetTask(ctx, "runat001")
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != store.StatusRunning || task.RunningAt == nil || jobCreatedAt.IsZero() {
		t.Fatalf("task %s running_at=%v job created at %v", task.Status, task.RunningAt, jobCreatedAt)
	}
	if !task.RunningAt.Before(jobCreatedAt) {
		t.Fatalf("running_at %v is not before Brain Job creation %v", task.RunningAt, jobCreatedAt)
	}
}
