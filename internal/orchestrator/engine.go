package orchestrator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/b0bby31/tars/internal/store"
)

const (
	cleanupTimeout  = 30 * time.Second
	taskLockStripes = 256
)

// ErrTaskTimeout indicates a Brain job exceeded its execution timeout.
var ErrTaskTimeout = errors.New("brain job timed out")

// SubmitTaskRequest describes a task submitted to the async engine.
type SubmitTaskRequest struct {
	Prompt         string
	BranchPrefix   string
	TimeoutSeconds *int
	Profile        string
	RepoURL        string
	ParentTaskID   *string
	Depth          int
}

// PodLogReader reads snapshot logs for a container inside a pod.
type PodLogReader func(ctx context.Context, namespace, podName, container string) (string, error)

// PodLogStreamer opens a log stream for a container inside a pod.
type PodLogStreamer func(ctx context.Context, namespace, podName, container string, tailLines *int64, follow bool) (io.ReadCloser, error)

// EngineOption customizes Engine behavior for testing.
type EngineOption func(*Engine)

// WithTaskIDGenerator overrides random task ID generation.
func WithTaskIDGenerator(fn func() (string, error)) EngineOption {
	return func(e *Engine) {
		if fn != nil {
			e.genTaskID = fn
		}
	}
}

// WithPodLogReader overrides snapshot pod log retrieval.
func WithPodLogReader(fn PodLogReader) EngineOption {
	return func(e *Engine) {
		if fn != nil {
			e.readPodLogs = fn
		}
	}
}

// WithPodLogStreamer overrides streaming pod log retrieval.
func WithPodLogStreamer(fn PodLogStreamer) EngineOption {
	return func(e *Engine) {
		if fn != nil {
			e.streamPodLogs = fn
		}
	}
}

// WithNow overrides the clock used by the engine and reconciler.
func WithNow(fn func() time.Time) EngineOption {
	return func(e *Engine) {
		if fn != nil {
			e.now = fn
		}
	}
}

// WithMetrics injects a custom Metrics instance.
func WithMetrics(m *Metrics) EngineOption {
	return func(e *Engine) {
		if m != nil {
			e.metrics = m
		}
	}
}

// Engine manages the asynchronous PostgreSQL-backed task lifecycle and K8s reconciliation.
type Engine struct {
	cfg           Config
	store         store.TaskStore
	kubeClient    kubernetes.Interface
	handsProvider HandsProvider
	metrics       *Metrics

	readPodLogs   PodLogReader
	streamPodLogs PodLogStreamer
	genTaskID     func() (string, error)
	now           func() time.Time

	queueCh     chan string
	reconcileCh chan struct{}

	taskLocks [taskLockStripes]sync.Mutex

	mu            sync.Mutex
	activeWorkers map[string]struct{}
	cancelFuncs   map[string]context.CancelFunc
}

// NewEngine constructs an Engine.
func NewEngine(
	cfg Config,
	taskStore store.TaskStore,
	kubeClient kubernetes.Interface,
	handsProvider HandsProvider,
	opts ...EngineOption,
) *Engine {
	queueSize := max(1024, cfg.MaxConcurrentTasks*16)
	e := &Engine{
		cfg:           cfg,
		store:         taskStore,
		kubeClient:    kubeClient,
		handsProvider: handsProvider,
		metrics:       NewMetrics(),
		genTaskID:     randomTaskID,
		now:           time.Now,
		queueCh:       make(chan string, queueSize),
		reconcileCh:   make(chan struct{}, 1),
		activeWorkers: make(map[string]struct{}),
		cancelFuncs:   make(map[string]context.CancelFunc),
	}
	e.readPodLogs = e.defaultReadPodLogs
	e.streamPodLogs = e.defaultStreamPodLogs
	for _, opt := range opts {
		opt(e)
	}
	return e
}

// Metrics returns the Prometheus metrics registry wrapper used by the engine.
func (e *Engine) Metrics() *Metrics {
	return e.metrics
}

func randomTaskID() (string, error) {
	var buf [4]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}

func (e *Engine) taskLock(taskID string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(taskID))
	return &e.taskLocks[h.Sum32()%taskLockStripes]
}

func (e *Engine) registerWorker(taskID string) {
	e.mu.Lock()
	e.activeWorkers[taskID] = struct{}{}
	e.mu.Unlock()
}

func (e *Engine) unregisterWorker(taskID string) {
	e.mu.Lock()
	delete(e.activeWorkers, taskID)
	e.mu.Unlock()
}

func (e *Engine) hasActiveWorker(taskID string) bool {
	e.mu.Lock()
	_, ok := e.activeWorkers[taskID]
	e.mu.Unlock()
	return ok
}

func (e *Engine) registerCancel(taskID string, cancel context.CancelFunc) {
	e.mu.Lock()
	e.cancelFuncs[taskID] = cancel
	e.mu.Unlock()
}

func (e *Engine) unregisterCancel(taskID string) {
	e.mu.Lock()
	delete(e.cancelFuncs, taskID)
	e.mu.Unlock()
}

func (e *Engine) cancelTaskContext(taskID string) {
	e.mu.Lock()
	cancel := e.cancelFuncs[taskID]
	e.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (e *Engine) triggerReconcile() {
	select {
	case e.reconcileCh <- struct{}{}:
	default:
	}
}

// SubmitTask persists a Queued task and enqueues it for background execution.
func (e *Engine) SubmitTask(ctx context.Context, req SubmitTaskRequest) (*store.Task, error) {
	taskID, err := e.genTaskID()
	if err != nil {
		return nil, fmt.Errorf("generate task id: %w", err)
	}

	branchPrefix := strings.TrimSpace(req.BranchPrefix)
	if branchPrefix == "" {
		branchPrefix = "feat"
	}
	profile := strings.TrimSpace(req.Profile)
	if profile == "" {
		profile = "default"
	}
	timeoutSeconds := e.cfg.TaskTimeoutSeconds
	if req.TimeoutSeconds != nil {
		timeoutSeconds = *req.TimeoutSeconds
	}

	task := &store.Task{
		TaskID:         taskID,
		ParentTaskID:   req.ParentTaskID,
		Depth:          req.Depth,
		Profile:        profile,
		Status:         store.StatusQueued,
		Prompt:         req.Prompt,
		BranchPrefix:   branchPrefix,
		RepoURL:        strings.TrimSpace(req.RepoURL),
		BranchName:     branchPrefix + "/" + taskID,
		TimeoutSeconds: timeoutSeconds,
		CreatedAt:      e.now().UTC(),
	}

	if err := e.store.CreateTask(ctx, task); err != nil {
		return nil, fmt.Errorf("create task in store: %w", err)
	}

	e.metrics.TasksTotal.WithLabelValues(metricProfileLabel(task.Profile), string(store.StatusQueued)).Inc()

	select {
	case e.queueCh <- taskID:
	default:
		errMsg := "task dispatch queue is full"
		_, _ = e.store.MarkTerminal(ctx, taskID, store.StatusFailed, e.now().UTC(), errMsg, nil, nil)
		return nil, errors.New(errMsg)
	}

	return e.store.GetTask(ctx, taskID)
}

// GetTask fetches a task by ID.
func (e *Engine) GetTask(ctx context.Context, taskID string) (*store.Task, error) {
	return e.store.GetTask(ctx, taskID)
}

// CancelTask cancels a task (and any active children), archives best-effort logs,
// and cleans up Brain and Hands resources.
func (e *Engine) CancelTask(ctx context.Context, taskID string) (*store.Task, error) {
	if _, err := e.store.GetTask(ctx, taskID); err != nil {
		return nil, err
	}

	// Use a detached bounded context for state mutation and cleanup so a client
	// disconnecting mid-cancel cannot leave the task stuck in ClaimingHands.
	opCtx, cancelOp := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancelOp()

	lock := e.taskLock(taskID)
	lock.Lock()

	task, err := e.store.GetTask(opCtx, taskID)
	if err != nil {
		lock.Unlock()
		return nil, err
	}
	if task.Status.IsTerminal() {
		lock.Unlock()
		return task, nil
	}

	e.cancelTaskContext(taskID)

	var logsPtr *string
	if task.BrainJobName != "" {
		if pod, ok := e.findBrainPod(opCtx, taskID); ok {
			logs := sanitizeForPostgres(e.readPodLogsWithFallback(opCtx, pod))
			logsPtr = &logs
		}
	}

	finishedAt := e.now().UTC()
	transitioned, err := e.store.MarkTerminal(
		opCtx,
		taskID,
		store.StatusCancelled,
		finishedAt,
		"cancelled by user",
		nil,
		logsPtr,
	)
	if err != nil && logsPtr != nil {
		slog.Warn("failed archiving logs during cancel; retrying without logs", "task_id", taskID, "error", err)
		transitioned, err = e.store.MarkTerminal(
			opCtx,
			taskID,
			store.StatusCancelled,
			finishedAt,
			"cancelled by user",
			nil,
			nil,
		)
	}
	if err != nil {
		lock.Unlock()
		return nil, fmt.Errorf("mark task cancelled: %w", err)
	}
	if transitioned {
		e.observeTerminalMetrics(task, store.StatusCancelled, finishedAt)
	}

	// Release the stripe lock before resource cleanup and recursive child cancellation
	// so parent and child tasks hashing to the same stripe cannot deadlock.
	lock.Unlock()

	e.cleanupTaskResources(opCtx, task)

	children, err := e.store.ListChildTasks(opCtx, taskID)
	if err == nil {
		for _, child := range children {
			if !child.Status.IsTerminal() {
				if _, cErr := e.CancelTask(opCtx, child.TaskID); cErr != nil {
					slog.Warn("failed cascade-cancelling child task",
						"parent_task_id", taskID,
						"child_task_id", child.TaskID,
						"error", cErr,
					)
				}
			}
		}
	}

	e.triggerReconcile()
	return e.store.GetTask(opCtx, taskID)
}

func (e *Engine) processQueuedTask(parentCtx context.Context, taskID string) {
	e.registerWorker(taskID)
	defer e.unregisterWorker(taskID)

	task, err := e.store.GetTask(parentCtx, taskID)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) {
			slog.Warn("failed loading queued task", "task_id", taskID, "error", err)
		}
		return
	}
	if task.Status != store.StatusQueued {
		return
	}

	claimName := "agy-hands-" + taskID
	claimNamespace := e.cfg.SandboxNamespace
	startedAt := e.now().UTC()

	ok, err := e.store.MarkClaimingHands(parentCtx, taskID, claimName, claimNamespace, startedAt)
	if err != nil {
		slog.Warn("failed marking task ClaimingHands", "task_id", taskID, "error", err)
		return
	}
	if !ok {
		return
	}
	task.StartedAt = &startedAt
	task.HandsClaimName = claimName
	task.HandsNamespace = claimNamespace

	taskCtx, cancel := context.WithCancel(parentCtx)
	e.registerCancel(taskID, cancel)
	defer func() {
		cancel()
		e.unregisterCancel(taskID)
	}()

	claimStart := e.now()
	hands, err := e.handsProvider.Claim(taskCtx, ClaimRequest{
		Warmpool:      e.cfg.SandboxWarmpool,
		Namespace:     claimNamespace,
		ClaimName:     claimName,
		ReadyTimeout:  time.Duration(e.cfg.SandboxReadyTimeoutSeconds) * time.Second,
		ShutdownAfter: time.Duration(task.TimeoutSeconds+e.cfg.SafetyTTLBufferSeconds) * time.Second,
	})
	e.metrics.HandsClaimDurationSecond.WithLabelValues(metricProfileLabel(task.Profile)).Observe(e.now().Sub(claimStart).Seconds())

	if err != nil {
		if parentCtx.Err() != nil {
			// Orchestrator is shutting down; leave task ClaimingHands for startup recovery.
			return
		}
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), cleanupTimeout)
		_ = e.handsProvider.DeleteClaim(cleanupCtx, claimName, claimNamespace)
		cancelCleanup()

		if taskCtx.Err() != nil {
			// Cancelled mid-claim via CancelTask.
			return
		}
		e.failBeforeRunning(task, fmt.Sprintf("claim hands failed: %v", err))
		return
	}

	// Persist the claimed sandbox ID right away so startup recovery preserves it
	// if shutdown occurs after Job creation before MarkRunning completes.
	if setErr := e.store.SetHandsSandboxID(parentCtx, taskID, hands.SandboxID); setErr != nil {
		slog.Warn("failed persisting hands_sandbox_id", "task_id", taskID, "error", setErr)
	}
	task.HandsSandboxID = hands.SandboxID

	slog.Info("task claimed hands sandbox",
		"task_id", taskID,
		"profile", task.Profile,
		"hands_sandbox_id", hands.SandboxID,
		"claim", claimName,
	)

	// Re-check store state in case CancelTask arrived right as Claim finished.
	latest, getErr := e.store.GetTask(parentCtx, taskID)
	if getErr != nil || latest.Status.IsTerminal() {
		e.terminateHandsBestEffort(taskID, claimName, hands)
		return
	}

	brainName, err := e.createBrainResources(taskCtx, task, hands.SandboxID)
	if err != nil {
		if parentCtx.Err() != nil {
			return
		}
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), cleanupTimeout)
		e.cleanupBrainResources(cleanupCtx, taskID)
		cancelCleanup()
		e.terminateHandsBestEffort(taskID, claimName, hands)

		if taskCtx.Err() != nil {
			return
		}
		e.failBeforeRunning(task, fmt.Sprintf("create brain resources failed: %v", err))
		return
	}

	marked, err := e.store.MarkRunning(parentCtx, taskID, hands.SandboxID, brainName, e.now().UTC())
	if err != nil {
		if parentCtx.Err() != nil {
			return
		}
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), cleanupTimeout)
		e.cleanupBrainResources(cleanupCtx, taskID)
		cancelCleanup()
		e.terminateHandsBestEffort(taskID, claimName, hands)
		e.failBeforeRunning(task, fmt.Sprintf("mark task running failed: %v", err))
		return
	}
	if !marked {
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), cleanupTimeout)
		e.cleanupBrainResources(cleanupCtx, taskID)
		cancelCleanup()
		e.terminateHandsBestEffort(taskID, claimName, hands)
		return
	}

	e.triggerReconcile()
}

func (e *Engine) failBeforeRunning(task *store.Task, errMsg string) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()

	finishedAt := e.now().UTC()
	ok, err := e.store.MarkTerminal(
		cleanupCtx,
		task.TaskID,
		store.StatusFailed,
		finishedAt,
		sanitizeForPostgres(errMsg),
		nil,
		nil,
	)
	if err != nil {
		slog.Warn("failed marking task Failed", "task_id", task.TaskID, "error", err)
		return
	}
	if ok {
		e.observeTerminalMetrics(task, store.StatusFailed, finishedAt)
	}
}

func (e *Engine) terminateHandsBestEffort(taskID, claimName string, hands *ClaimedHands) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	if hands != nil && hands.Terminate != nil {
		if err := hands.Terminate(cleanupCtx); err != nil {
			slog.Warn("failed terminating Hands sandbox", "task_id", taskID, "claim", claimName, "error", err)
		}
		return
	}
	if err := e.handsProvider.DeleteClaim(cleanupCtx, claimName, e.cfg.SandboxNamespace); err != nil {
		slog.Warn("failed deleting Hands claim", "task_id", taskID, "claim", claimName, "error", err)
	}
}

func (e *Engine) createBrainResources(
	ctx context.Context,
	task *store.Task,
	handsSandboxID string,
) (string, error) {
	brainName := "agy-brain-" + task.TaskID
	cmName := "task-cfg-" + task.TaskID

	policyBytes, err := os.ReadFile(e.cfg.PolicyFile)
	if err != nil {
		return "", fmt.Errorf("read policy file %s: %w", e.cfg.PolicyFile, err)
	}

	instruction := BuildTaskInstruction(task.Prompt, task.BranchPrefix, task.TaskID, e.cfg.SandboxWorkspaceDir)
	jobManifest := BuildBrainJob(e.cfg, task.TaskID, brainName, cmName, instruction, task.TimeoutSeconds)

	createdJob, err := e.kubeClient.BatchV1().Jobs(e.cfg.OrchestratorNamespace).Create(
		ctx,
		jobManifest,
		metav1.CreateOptions{},
	)
	if err != nil {
		return "", fmt.Errorf("create brain job %s: %w", brainName, err)
	}

	mcpCfg := BuildMCPConfig(
		e.cfg.SandboxRouterURL,
		handsSandboxID,
		e.cfg.SandboxNamespace,
		e.cfg.SandboxMCPPort,
		e.cfg.SandboxMCPPath,
	)
	cmManifest, err := BuildTaskConfigMap(
		cmName,
		e.cfg.OrchestratorNamespace,
		task.TaskID,
		mcpCfg,
		string(policyBytes),
		createdJob,
	)
	if err != nil {
		return "", err
	}

	if _, err := e.kubeClient.CoreV1().ConfigMaps(e.cfg.OrchestratorNamespace).Create(
		ctx,
		cmManifest,
		metav1.CreateOptions{},
	); err != nil {
		return "", fmt.Errorf("create task configmap %s: %w", cmName, err)
	}

	return brainName, nil
}

func (e *Engine) findBrainPod(ctx context.Context, taskID string) (*corev1.Pod, bool) {
	pods, err := e.kubeClient.CoreV1().Pods(e.cfg.OrchestratorNamespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("task-id=%s,role=brain", taskID),
	})
	if err != nil || len(pods.Items) == 0 {
		return nil, false
	}
	pod := pods.Items[0]
	return &pod, true
}

func (e *Engine) defaultReadPodLogs(ctx context.Context, namespace, podName, container string) (string, error) {
	raw, err := e.kubeClient.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{
		Container: container,
	}).DoRaw(ctx)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func (e *Engine) defaultStreamPodLogs(
	ctx context.Context,
	namespace string,
	podName string,
	container string,
	tailLines *int64,
	follow bool,
) (io.ReadCloser, error) {
	opts := &corev1.PodLogOptions{
		Container: container,
		Follow:    follow,
		TailLines: tailLines,
	}
	return e.kubeClient.CoreV1().Pods(namespace).GetLogs(podName, opts).Stream(ctx)
}

func (e *Engine) readPodLogsWithFallback(ctx context.Context, pod *corev1.Pod) string {
	ns := e.cfg.OrchestratorNamespace
	if logs, err := e.readPodLogs(ctx, ns, pod.Name, "agy"); err == nil {
		return logs
	} else {
		slog.Warn("could not read 'agy' logs; trying fallback", "pod", pod.Name, "error", err)
	}

	if seedLogs, err := e.readPodLogs(ctx, ns, pod.Name, "seed-home"); err == nil {
		return "[seed-home logs]\n" + seedLogs
	}

	return formatPodStatus(pod)
}

func formatPodStatus(pod *corev1.Pod) string {
	parts := []string{
		fmt.Sprintf("phase=%s", pod.Status.Phase),
		fmt.Sprintf("reason=%s", pod.Status.Reason),
		fmt.Sprintf("message=%s", pod.Status.Message),
	}
	for _, cs := range pod.Status.InitContainerStatuses {
		parts = append(parts, fmt.Sprintf("initContainer %s: ready=%t state=%+v", cs.Name, cs.Ready, cs.State))
	}
	for _, cs := range pod.Status.ContainerStatuses {
		parts = append(parts, fmt.Sprintf("container %s: ready=%t state=%+v", cs.Name, cs.Ready, cs.State))
	}
	return strings.Join(parts, " | ")
}

func (e *Engine) cleanupBrainResources(ctx context.Context, taskID string) {
	brainName := "agy-brain-" + taskID
	cmName := "task-cfg-" + taskID
	propagation := metav1.DeletePropagationBackground

	if err := e.kubeClient.BatchV1().Jobs(e.cfg.OrchestratorNamespace).Delete(
		ctx,
		brainName,
		metav1.DeleteOptions{PropagationPolicy: &propagation},
	); err != nil && !apierrors.IsNotFound(err) {
		slog.Warn("failed deleting Brain Job", "task_id", taskID, "job", brainName, "error", err)
	}

	if err := e.kubeClient.CoreV1().ConfigMaps(e.cfg.OrchestratorNamespace).Delete(
		ctx,
		cmName,
		metav1.DeleteOptions{},
	); err != nil && !apierrors.IsNotFound(err) {
		slog.Warn("failed deleting ConfigMap", "task_id", taskID, "configmap", cmName, "error", err)
	}
}

func (e *Engine) cleanupTaskResources(ctx context.Context, task *store.Task) {
	e.cleanupBrainResources(ctx, task.TaskID)

	claimName := task.HandsClaimName
	if claimName == "" {
		claimName = "agy-hands-" + task.TaskID
	}
	claimNS := task.HandsNamespace
	if claimNS == "" {
		claimNS = e.cfg.SandboxNamespace
	}
	if err := e.handsProvider.DeleteClaim(ctx, claimName, claimNS); err != nil {
		slog.Warn("failed deleting Hands SandboxClaim",
			"task_id", task.TaskID,
			"claim", claimName,
			"namespace", claimNS,
			"error", err,
		)
	}
}

func (e *Engine) observeTerminalMetrics(task *store.Task, status store.TaskStatus, finishedAt time.Time) {
	pLabel := metricProfileLabel(task.Profile)
	e.metrics.TasksTotal.WithLabelValues(pLabel, string(status)).Inc()
	start := task.CreatedAt
	if task.StartedAt != nil {
		start = *task.StartedAt
	}
	if !start.IsZero() && finishedAt.After(start) {
		e.metrics.TaskDurationSeconds.WithLabelValues(pLabel, string(status)).Observe(finishedAt.Sub(start).Seconds())
	}
}

func extractResultJSON(logs string) json.RawMessage {
	trimmed := strings.TrimSpace(logs)
	if !strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}") {
		return nil
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return nil
	}
	return json.RawMessage(trimmed)
}

func sanitizeForPostgres(s string) string {
	valid := strings.ToValidUTF8(s, "\uFFFD")
	return strings.ReplaceAll(valid, "\x00", "")
}
