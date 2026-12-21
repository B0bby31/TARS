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
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	store "github.com/b0bby31/tars/internal/taskstore"
	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
	"github.com/b0bby31/tars/pkg/contract"
)

const (
	cleanupTimeout  = 30 * time.Second
	logReadTimeout  = 5 * time.Second
	taskLockStripes = 256
)

var (
	// ErrTaskTimeout indicates a Brain job exceeded its execution timeout.
	ErrTaskTimeout = errors.New("brain job timed out")
	// ErrTaskForbidden indicates an authenticated /mcp caller tried to inspect
	// or cancel a task outside its parent scope.
	ErrTaskForbidden = errors.New("caller is not authorized to access task")
)

// TaskTreeNode represents a task and its spawned descendant tasks.
type TaskTreeNode struct {
	Task     *store.Task     `json:"task"`
	Children []*TaskTreeNode `json:"children"`
}

// WaitForTasksResult describes the outcome of WaitForTasks.
type WaitForTasksResult struct {
	Completed bool          `json:"completed"`
	TimedOut  bool          `json:"timed_out"`
	Tasks     []*store.Task `json:"tasks"`
}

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

// WithProfileSource serves AgentProfile/SkillPack CRs to the engine. Without
// one, only the built-in "default" profile is available.
func WithProfileSource(src ProfileSource) EngineOption {
	return func(e *Engine) {
		e.profiles = src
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

	profiles      ProfileSource
	readPodLogs   PodLogReader
	streamPodLogs PodLogStreamer
	genTaskID     func() (string, error)
	now           func() time.Time

	queueCh     chan string
	reconcileCh chan struct{}

	streamStopCh   chan struct{}
	streamStopOnce sync.Once
	cascadeWG      sync.WaitGroup

	taskLocks  [taskLockStripes]sync.Mutex
	spawnLocks [taskLockStripes]sync.Mutex

	// admitMu serializes the in-flight count and the Queued -> ClaimingHands
	// transition across workers (see admitTask).
	admitMu sync.Mutex

	mu             sync.Mutex
	shuttingDown   bool
	queuedTasks    map[string]struct{}
	activeWorkers  map[string]struct{}
	cancelFuncs    map[string]context.CancelFunc
	pendingCleanup map[string]*store.Task
	cascading      map[string]struct{}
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
		cfg:            cfg,
		store:          taskStore,
		kubeClient:     kubeClient,
		handsProvider:  handsProvider,
		metrics:        NewMetrics(),
		genTaskID:      randomTaskID,
		now:            time.Now,
		queueCh:        make(chan string, queueSize),
		reconcileCh:    make(chan struct{}, 1),
		streamStopCh:   make(chan struct{}),
		queuedTasks:    make(map[string]struct{}),
		activeWorkers:  make(map[string]struct{}),
		cancelFuncs:    make(map[string]context.CancelFunc),
		pendingCleanup: make(map[string]*store.Task),
		cascading:      make(map[string]struct{}),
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

// ShutdownStreams closes all open SSE log-follow streams during graceful server shutdown
// without cancelling non-streaming HTTP requests.
func (e *Engine) ShutdownStreams() {
	e.streamStopOnce.Do(func() {
		close(e.streamStopCh)
	})
}

func randomTaskID() (string, error) {
	var buf [8]byte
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

func (e *Engine) parentSpawnLock(parentTaskID string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(parentTaskID))
	return &e.spawnLocks[h.Sum32()%taskLockStripes]
}

// MintParentToken mints a per-parent HMAC Bearer token scoped to parentTaskID.
func (e *Engine) MintParentToken(parentTaskID string) (string, error) {
	return mintParentToken(e.cfg.APIToken, parentTaskID)
}

// VerifyParentToken validates a scoped parent MCP token against both its HMAC
// signature and current parent task liveness/eligibility in TaskStore.
func (e *Engine) VerifyParentToken(ctx context.Context, token string) (*MCPCaller, error) {
	parentTaskID, ok := parseAndVerifyParentToken(e.cfg.APIToken, token)
	if !ok {
		return nil, ErrInvalidParentToken
	}
	parentTask, err := e.store.GetTask(ctx, parentTaskID)
	if err != nil {
		return nil, fmt.Errorf("load parent task %s: %w", parentTaskID, err)
	}
	if parentTask.Status.IsTerminal() {
		return nil, ErrParentNotActive
	}
	if parentTask.Depth != 0 {
		return nil, ErrMaxDepthExceeded
	}
	parentSpec, err := e.taskProfile(parentTask)
	if err != nil {
		return nil, fmt.Errorf("load parent profile %q: %w", parentTask.Profile, err)
	}
	if parentSpec.Orchestration == nil || !parentSpec.Orchestration.AllowSpawn {
		return nil, ErrParentSpawnNotAllowed
	}
	return &MCPCaller{
		IsAdmin:      false,
		ParentTaskID: parentTaskID,
		ParentSpec:   parentSpec,
	}, nil
}

// AuthorizeTaskAccess verifies that caller is permitted to read or cancel taskID.
func (e *Engine) AuthorizeTaskAccess(ctx context.Context, caller *MCPCaller, taskID string) (*store.Task, error) {
	if caller == nil {
		return nil, ErrTaskForbidden
	}
	task, err := e.store.GetTask(ctx, taskID)
	if err != nil {
		if !caller.IsAdmin && errors.Is(err, store.ErrNotFound) {
			return nil, fmt.Errorf("%w: %s", ErrTaskForbidden, taskID)
		}
		return nil, err
	}
	if caller.IsAdmin {
		return task, nil
	}
	if task.ParentTaskID == nil || *task.ParentTaskID != caller.ParentTaskID {
		return nil, fmt.Errorf("%w: %s", ErrTaskForbidden, taskID)
	}
	return task, nil
}

func (e *Engine) enqueueTask(taskID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, alreadyQueued := e.queuedTasks[taskID]; alreadyQueued {
		return true
	}
	select {
	case e.queueCh <- taskID:
		e.queuedTasks[taskID] = struct{}{}
		return true
	default:
		return false
	}
}

func (e *Engine) isQueued(taskID string) bool {
	e.mu.Lock()
	_, ok := e.queuedTasks[taskID]
	e.mu.Unlock()
	return ok
}

func (e *Engine) startWorker(taskID string) {
	e.mu.Lock()
	delete(e.queuedTasks, taskID)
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

func (e *Engine) addPendingCleanup(task *store.Task) {
	if task == nil {
		return
	}
	cp := *task
	e.mu.Lock()
	e.pendingCleanup[task.TaskID] = &cp
	e.mu.Unlock()
}

func (e *Engine) listPendingCleanup() []*store.Task {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]*store.Task, 0, len(e.pendingCleanup))
	for _, t := range e.pendingCleanup {
		out = append(out, t)
	}
	return out
}

func (e *Engine) clearPendingCleanup(taskID string) {
	e.mu.Lock()
	delete(e.pendingCleanup, taskID)
	e.mu.Unlock()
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
	profile, profileSpec, skillPacks, err := e.resolveProfileForSubmit(strings.TrimSpace(req.Profile))
	if err != nil {
		return nil, err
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
		ProfileSpec:    profileSpec,
		SkillPacks:     skillPacks,
	}

	if err := e.store.CreateTask(ctx, task); err != nil {
		return nil, fmt.Errorf("create task in store: %w", err)
	}

	e.metrics.TasksTotal.WithLabelValues(metricProfileLabel(task.Profile), string(store.StatusQueued)).Inc()

	if !e.enqueueTask(taskID) {
		errMsg := "task dispatch queue is full"
		finishedAt := e.now().UTC()
		if ok, mErr := e.store.MarkTerminal(ctx, taskID, store.StatusFailed, finishedAt, errMsg, nil, nil); mErr == nil && ok {
			e.observeTerminalMetrics(task, store.StatusFailed, finishedAt)
		}
		return nil, errors.New(errMsg)
	}

	return task, nil
}

// SpawnChildTask enqueues a child task under parentTaskID while enforcing
// recursion depth <= 1, allowedChildProfiles, and maxChildren guardrails.
func (e *Engine) SpawnChildTask(ctx context.Context, parentTaskID string, req SubmitTaskRequest) (*store.Task, error) {
	spawnLock := e.parentSpawnLock(parentTaskID)
	spawnLock.Lock()
	defer spawnLock.Unlock()

	parentTask, err := e.store.GetTask(ctx, parentTaskID)
	if err != nil {
		return nil, err
	}
	if parentTask.Status.IsTerminal() {
		return nil, ErrParentNotActive
	}
	if parentTask.Depth != 0 {
		return nil, ErrMaxDepthExceeded
	}
	parentSpec, err := e.taskProfile(parentTask)
	if err != nil {
		return nil, fmt.Errorf("resolve parent profile %q: %w", parentTask.Profile, err)
	}
	if parentSpec.Orchestration == nil || !parentSpec.Orchestration.AllowSpawn {
		return nil, ErrChildProfileNotAllowed
	}

	childProfile := strings.TrimSpace(req.Profile)
	if childProfile == "" {
		childProfile = DefaultProfileName
	}
	if !slices.Contains(parentSpec.Orchestration.AllowedChildProfiles, childProfile) {
		return nil, fmt.Errorf("%w: %q", ErrChildProfileNotAllowed, childProfile)
	}

	if cp, _, err := e.lookupProfile(childProfile); err == nil {
		if cp.Spec.Orchestration != nil && cp.Spec.Orchestration.AllowSpawn {
			return nil, fmt.Errorf("%w: profile %q enables allowSpawn", ErrMaxDepthExceeded, childProfile)
		}
	}

	maxChildren := parentSpec.Orchestration.MaxChildren
	if maxChildren <= 0 {
		maxChildren = defaultMaxChildren
	}
	existing, err := e.store.ListChildTasks(ctx, parentTaskID)
	if err != nil {
		return nil, fmt.Errorf("list child tasks for %s: %w", parentTaskID, err)
	}
	// Children that failed before ever starting a Brain (e.g. dispatch queue
	// full or Hands claim failure) do not consume the parent's lifetime
	// maxChildren budget, while queued/running/succeeded/timed-out/cancelled and
	// post-start failed children do. To prevent runaway retries against a broken
	// warmpool or full queue, total spawn attempts are also capped at 2*maxChildren.
	countedChildren := 0
	for _, child := range existing {
		if child.Status == store.StatusFailed && child.RunningAt == nil {
			continue
		}
		countedChildren++
	}
	maxTotalAttempts := maxChildren * 2
	if countedChildren >= maxChildren || len(existing) >= maxTotalAttempts {
		return nil, fmt.Errorf("%w (%d)", ErrMaxChildrenExceeded, maxChildren)
	}

	parentIDCopy := parentTaskID
	req.Profile = childProfile
	req.ParentTaskID = &parentIDCopy
	req.Depth = parentTask.Depth + 1

	child, err := e.SubmitTask(ctx, req)
	if err != nil {
		return nil, err
	}
	e.metrics.ChildTasksSpawnedTotal.WithLabelValues(
		metricProfileLabel(parentTask.Profile),
		metricProfileLabel(child.Profile),
	).Inc()
	slog.Info("spawned child task",
		"task_id", child.TaskID,
		"parent_task_id", parentTaskID,
		"profile", child.Profile,
		"depth", child.Depth,
	)
	return child, nil
}

// GetTask fetches a task by ID.
func (e *Engine) GetTask(ctx context.Context, taskID string) (*store.Task, error) {
	return e.store.GetTask(ctx, taskID)
}

// GetTaskTree returns taskID and its recursive tree of spawned child tasks.
func (e *Engine) GetTaskTree(ctx context.Context, taskID string) (*TaskTreeNode, error) {
	rootTask, err := e.store.GetTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	visited := map[string]bool{taskID: true}
	return e.buildTaskTreeNode(ctx, rootTask, 0, visited)
}

func (e *Engine) buildTaskTreeNode(ctx context.Context, task *store.Task, depth int, visited map[string]bool) (*TaskTreeNode, error) {
	node := &TaskTreeNode{
		Task:     task,
		Children: []*TaskTreeNode{},
	}
	if depth >= 8 {
		return node, nil
	}
	children, err := e.store.ListChildTasks(ctx, task.TaskID)
	if err != nil {
		return nil, fmt.Errorf("list child tasks for %s: %w", task.TaskID, err)
	}
	for _, child := range children {
		if visited[child.TaskID] {
			continue
		}
		visited[child.TaskID] = true
		childNode, err := e.buildTaskTreeNode(ctx, child, depth+1, visited)
		if err != nil {
			return nil, err
		}
		node.Children = append(node.Children, childNode)
	}
	return node, nil
}

// WaitForTasks polls until all specified taskIDs reach a terminal state,
// caller's parent task becomes terminal, or timeout elapses.
func (e *Engine) WaitForTasks(ctx context.Context, caller *MCPCaller, taskIDs []string, timeout time.Duration) (*WaitForTasksResult, error) {
	if len(taskIDs) == 0 {
		return nil, errors.New("task_ids must not be empty")
	}
	uniqueIDs := make([]string, 0, len(taskIDs))
	seen := make(map[string]bool, len(taskIDs))
	for _, id := range taskIDs {
		id = strings.TrimSpace(id)
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		uniqueIDs = append(uniqueIDs, id)
	}
	if len(uniqueIDs) == 0 {
		return nil, errors.New("task_ids must contain at least one non-empty task ID")
	}

	tasks := make([]*store.Task, len(uniqueIDs))
	allTerminal := true
	for i, id := range uniqueIDs {
		t, err := e.AuthorizeTaskAccess(ctx, caller, id)
		if err != nil {
			return nil, err
		}
		tasks[i] = t
		if !t.Status.IsTerminal() {
			allTerminal = false
		}
	}
	if allTerminal {
		return &WaitForTasksResult{Completed: true, Tasks: tasks}, nil
	}

	waitCtx := ctx
	var cancelTimeout context.CancelFunc
	if timeout > 0 {
		waitCtx, cancelTimeout = context.WithTimeout(ctx, timeout)
		defer cancelTimeout()
	}

	ticker := time.NewTicker(e.pollInterval())
	defer ticker.Stop()

	for {
		select {
		case <-e.streamStopCh:
			return &WaitForTasksResult{Completed: false, Tasks: tasks}, nil
		case <-waitCtx.Done():
			timedOut := timeout > 0 && errors.Is(waitCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil
			return &WaitForTasksResult{Completed: false, TimedOut: timedOut, Tasks: tasks}, nil
		case <-ticker.C:
		}

		allTerminal = true
		for i, id := range uniqueIDs {
			if tasks[i] != nil && tasks[i].Status.IsTerminal() {
				continue
			}
			t, err := e.store.GetTask(waitCtx, id)
			if err != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
					return &WaitForTasksResult{Completed: false, TimedOut: true, Tasks: tasks}, nil
				}
				return nil, err
			}
			tasks[i] = t
			if !t.Status.IsTerminal() {
				allTerminal = false
			}
		}
		if allTerminal {
			return &WaitForTasksResult{Completed: true, Tasks: tasks}, nil
		}
		if caller != nil && !caller.IsAdmin && caller.ParentTaskID != "" {
			if parent, err := e.store.GetTask(waitCtx, caller.ParentTaskID); err == nil && parent.Status.IsTerminal() {
				return &WaitForTasksResult{Completed: false, Tasks: tasks}, nil
			}
		}
	}
}

// CancelTask cancels a task (and any active children), archives best-effort logs,
// and cleans up Brain and Hands resources.
func (e *Engine) CancelTask(ctx context.Context, taskID string) (*store.Task, error) {
	return e.cancelTaskWithReason(ctx, taskID, "cancelled by user")
}

func (e *Engine) cancelTaskWithReason(ctx context.Context, taskID, reason string) (*store.Task, error) {
	if _, err := e.store.GetTask(ctx, taskID); err != nil {
		return nil, err
	}

	lock := e.taskLock(taskID)
	lock.Lock()

	dbCtx, cancelDB := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancelDB()

	task, err := e.store.GetTask(dbCtx, taskID)
	if err != nil {
		lock.Unlock()
		return nil, err
	}
	if task.Status.IsTerminal() {
		lock.Unlock()
		e.dispatchCascadeCancel(taskID, "parent task "+string(task.Status))
		return task, nil
	}

	e.cancelTaskContext(taskID)

	// Give log collection its own short timeout so a slow pod log read cannot
	// exhaust the cleanup budget.
	var logsPtr *string
	if task.BrainJobName != "" {
		logCtx, cancelLogs := context.WithTimeout(context.Background(), logReadTimeout)
		if pod, ok := e.findBrainPod(logCtx, taskID); ok {
			logs := sanitizeForPostgres(e.readPodLogsWithFallback(logCtx, pod))
			logsPtr = &logs
		}
		cancelLogs()
	}

	finishedAt := e.now().UTC()
	cleanReason := sanitizeForPostgres(reason)
	transitioned, err := e.store.MarkTerminal(
		dbCtx,
		taskID,
		store.StatusCancelled,
		finishedAt,
		cleanReason,
		nil,
		logsPtr,
	)
	if err != nil && logsPtr != nil {
		slog.Warn("failed archiving logs during cancel; retrying without logs", "task_id", taskID, "error", err)
		transitioned, err = e.store.MarkTerminal(
			dbCtx,
			taskID,
			store.StatusCancelled,
			finishedAt,
			cleanReason,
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

	cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), cleanupTimeout)
	if !e.cleanupTaskResources(cleanupCtx, task) {
		e.addPendingCleanup(task)
	}
	cancelCleanup()

	// Cascade child cancellations asynchronously so HTTP/MCP cancel requests
	// return promptly without blocking up to N * cleanupTimeout.
	e.dispatchCascadeCancel(taskID, "parent task cancelled")

	e.triggerReconcile()
	readCtx, cancelRead := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancelRead()
	return e.store.GetTask(readCtx, taskID)
}

func (e *Engine) waitForCascades() {
	e.cascadeWG.Wait()
}

func (e *Engine) shutdownCascades() {
	e.mu.Lock()
	e.shuttingDown = true
	e.mu.Unlock()
	e.cascadeWG.Wait()
}

func (e *Engine) dispatchCascadeCancel(parentTaskID, reason string) {
	key := "parent:" + parentTaskID
	e.mu.Lock()
	if e.shuttingDown {
		e.mu.Unlock()
		return
	}
	if _, exists := e.cascading[key]; exists {
		e.mu.Unlock()
		return
	}
	e.cascading[key] = struct{}{}
	e.cascadeWG.Add(1)
	e.mu.Unlock()

	go func() {
		defer e.cascadeWG.Done()
		defer func() {
			e.mu.Lock()
			delete(e.cascading, key)
			e.mu.Unlock()
		}()
		spawnLock := e.parentSpawnLock(parentTaskID)
		spawnLock.Lock()
		spawnLock.Unlock()
		e.cascadeCancelChildren(parentTaskID, reason)
	}()
}

func (e *Engine) dispatchChildCancel(childTaskID, reason string) {
	key := "child:" + childTaskID
	e.mu.Lock()
	if e.shuttingDown {
		e.mu.Unlock()
		return
	}
	if _, exists := e.cascading[key]; exists {
		e.mu.Unlock()
		return
	}
	e.cascading[key] = struct{}{}
	e.cascadeWG.Add(1)
	e.mu.Unlock()

	go func() {
		defer e.cascadeWG.Done()
		defer func() {
			e.mu.Lock()
			delete(e.cascading, key)
			e.mu.Unlock()
		}()
		cancelCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		if child, gErr := e.store.GetTask(cancelCtx, childTaskID); gErr == nil {
			if child.Status.IsTerminal() {
				return
			}
			if child.Status == store.StatusRunning {
				if termStatus, rErr := e.reconcileRunningTaskLocked(cancelCtx, child, true); rErr == nil && termStatus.IsTerminal() {
					return
				}
			}
		}
		if _, err := e.cancelTaskWithReason(cancelCtx, childTaskID, reason); err != nil {
			slog.Warn("failed cascade-cancelling orphaned child task",
				"child_task_id", childTaskID,
				"reason", reason,
				"error", err,
			)
		}
	}()
}

func (e *Engine) cascadeCancelChildren(parentTaskID, reason string) {
	listCtx, cancelList := context.WithTimeout(context.Background(), cleanupTimeout)
	children, err := e.store.ListChildTasks(listCtx, parentTaskID)
	cancelList()
	if err != nil {
		slog.Warn("failed listing child tasks for cascade cancel", "parent_task_id", parentTaskID, "error", err)
		return
	}
	for _, child := range children {
		if child.Status.IsTerminal() {
			continue
		}
		childCtx, cancelChild := context.WithTimeout(context.Background(), cleanupTimeout)
		if child.Status == store.StatusRunning {
			if termStatus, rErr := e.reconcileRunningTaskLocked(childCtx, child, true); rErr == nil && termStatus.IsTerminal() {
				cancelChild()
				continue
			}
		}
		_, cErr := e.cancelTaskWithReason(childCtx, child.TaskID, reason)
		cancelChild()
		if cErr != nil {
			slog.Warn("failed cascade-cancelling child task",
				"parent_task_id", parentTaskID,
				"child_task_id", child.TaskID,
				"error", cErr,
			)
		}
	}
}

func (e *Engine) processQueuedTask(parentCtx context.Context, taskID string) {
	e.startWorker(taskID)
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

	spec, err := e.taskProfile(task)
	if err != nil {
		e.failBeforeRunning(task, fmt.Sprintf("resolve profile %q: %v", task.Profile, err))
		return
	}

	isMeta := task.Depth == 0 && spec.Orchestration != nil && spec.Orchestration.AllowSpawn
	usesHands := spec.Hands.Provider != providerNone
	var claimName, claimNamespace string
	if usesHands {
		claimName = "agy-hands-" + taskID
		claimNamespace = orDefault(spec.Hands.Namespace, e.cfg.SandboxNamespace)
	}

	startedAt, ok, err := e.tryAdmitTask(parentCtx, taskID, claimName, claimNamespace, isMeta)
	if err != nil {
		if parentCtx.Err() == nil {
			slog.Warn("failed admitting task", "task_id", taskID, "error", err)
		}
		// The task stays Queued; ReconcileOnce re-enqueues it once capacity opens.
		return
	}
	if !ok {
		slog.Debug("task deferred at admission capacity",
			"task_id", taskID,
			"meta_orchestrator", isMeta,
		)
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

	var hands *ClaimedHands
	var handsSandboxID string
	if usesHands {
		claimStart := e.now()
		hands, err = e.handsProvider.Claim(taskCtx, ClaimRequest{
			Warmpool:      orDefault(spec.Hands.Warmpool, e.cfg.SandboxWarmpool),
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
			if delErr := e.handsProvider.DeleteClaim(cleanupCtx, claimName, claimNamespace); delErr != nil {
				e.addPendingCleanup(task)
			}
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
		handsSandboxID = hands.SandboxID

		slog.Info("task claimed hands sandbox",
			"task_id", taskID,
			"profile", task.Profile,
			"hands_sandbox_id", hands.SandboxID,
			"claim", claimName,
		)

		// Re-check store state in case CancelTask arrived right as Claim finished.
		latest, getErr := e.store.GetTask(parentCtx, taskID)
		if getErr != nil || latest.Status.IsTerminal() {
			e.terminateHandsBestEffort(task, hands)
			return
		}

		// Two-sided read-only enforcement: the Brain gets a read-only allowlist via
		// capabilities.json, and Hands must itself refuse writes. Verify the claimed
		// sandbox really runs with HANDS_READ_ONLY=true instead of trusting the
		// profile's warmpool name; fail closed otherwise.
		if spec.Hands.ReadOnly && !hands.ReadOnly {
			e.terminateHandsBestEffort(task, hands)
			e.failBeforeRunning(task, fmt.Sprintf(
				"profile requires read-only Hands but sandbox %s (warmpool %q) does not set HANDS_READ_ONLY=true",
				hands.SandboxID, orDefault(spec.Hands.Warmpool, e.cfg.SandboxWarmpool)))
			return
		}
	} else {
		slog.Info("admitted hands-free task", "task_id", taskID, "profile", task.Profile, "depth", task.Depth)
		latest, getErr := e.store.GetTask(parentCtx, taskID)
		if getErr != nil || latest.Status.IsTerminal() {
			return
		}
	}

	// Stamp running_at before the Job exists: the harness starts its own
	// AGY_PRINT_TIMEOUT clock only after the pod starts, so the timeout deadline
	// (running_at + timeout_seconds) can never fall after the harness gives up.
	runningAt := e.now().UTC()
	brainName, err := e.createBrainResources(taskCtx, task, spec, handsSandboxID)
	if err != nil {
		if parentCtx.Err() != nil {
			return
		}
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), cleanupTimeout)
		if !e.cleanupBrainResources(cleanupCtx, taskID) {
			e.addPendingCleanup(task)
		}
		cancelCleanup()
		if usesHands {
			e.terminateHandsBestEffort(task, hands)
		}

		if taskCtx.Err() != nil {
			return
		}
		e.failBeforeRunning(task, fmt.Sprintf("create brain resources failed: %v", err))
		return
	}

	marked, err := e.store.MarkRunning(parentCtx, taskID, handsSandboxID, brainName, runningAt)
	if err != nil {
		if parentCtx.Err() != nil {
			return
		}
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), cleanupTimeout)
		if !e.cleanupBrainResources(cleanupCtx, taskID) {
			e.addPendingCleanup(task)
		}
		cancelCleanup()
		if usesHands {
			e.terminateHandsBestEffort(task, hands)
		}
		e.failBeforeRunning(task, fmt.Sprintf("mark task running failed: %v", err))
		return
	}
	if !marked {
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), cleanupTimeout)
		if !e.cleanupBrainResources(cleanupCtx, taskID) {
			e.addPendingCleanup(task)
		}
		cancelCleanup()
		if usesHands {
			e.terminateHandsBestEffort(task, hands)
		}
		return
	}

	e.triggerReconcile()
}

// tryAdmitTask atomically admits taskID into ClaimingHands in FIFO (CreatedAt) order
// when its partition (meta-orchestrator parents vs. worker/child tasks) is below capacity.
// When deferred behind full capacity or older queued tasks, it returns ok=false
// immediately so the worker goroutine is never held while waiting.
func (e *Engine) tryAdmitTask(ctx context.Context, taskID, claimName, claimNamespace string, isMeta bool) (time.Time, bool, error) {
	e.admitMu.Lock()

	active, err := e.store.ListActiveTasks(ctx)
	if err != nil {
		e.admitMu.Unlock()
		return time.Time{}, false, fmt.Errorf("list active tasks: %w", err)
	}

	var self *store.Task
	for _, t := range active {
		if t.TaskID == taskID {
			self = t
			break
		}
	}
	if self == nil || self.Status != store.StatusQueued {
		e.admitMu.Unlock()
		return time.Time{}, false, nil
	}

	inFlight := 0
	var olderQueuedIDs []string
	for _, t := range active {
		taskIsMeta, _ := e.classifyTask(t)
		if taskIsMeta != isMeta {
			continue
		}
		switch t.Status {
		case store.StatusClaimingHands, store.StatusRunning:
			inFlight++
		case store.StatusQueued:
			if t.TaskID != taskID && t.CreatedAt.Before(self.CreatedAt) {
				olderQueuedIDs = append(olderQueuedIDs, t.TaskID)
			}
		}
	}

	limit := e.partitionLimit(isMeta)
	if inFlight+len(olderQueuedIDs) >= limit {
		e.admitMu.Unlock()
		freeSlots := limit - inFlight
		for _, id := range olderQueuedIDs {
			if freeSlots <= 0 {
				break
			}
			if !e.hasActiveWorker(id) && e.enqueueTask(id) {
				freeSlots--
			}
		}
		return time.Time{}, false, nil
	}

	startedAt := e.now().UTC()
	ok, err := e.store.MarkClaimingHands(ctx, taskID, claimName, claimNamespace, startedAt)
	e.admitMu.Unlock()
	if err != nil {
		return time.Time{}, false, fmt.Errorf("mark task ClaimingHands: %w", err)
	}
	return startedAt, ok, nil
}

func (e *Engine) partitionLimit(isMeta bool) int {
	if isMeta {
		if e.cfg.MaxConcurrentOrchestrators > 0 {
			return e.cfg.MaxConcurrentOrchestrators
		}
		return 2
	}
	if e.cfg.MaxConcurrentTasks > 0 {
		return e.cfg.MaxConcurrentTasks
	}
	return 1
}

// classifyTask determines a task's admission partition (isMeta) and Hands usage
// with at most a single profile snapshot decode.
func (e *Engine) classifyTask(t *store.Task) (isMeta bool, usesHands bool) {
	hasExplicitHands := t.HandsClaimName != "" || t.HandsSandboxID != ""
	if t.Depth != 0 && hasExplicitHands {
		return false, true
	}
	spec, err := e.taskProfile(t)
	if err != nil {
		return false, true
	}
	isMeta = t.Depth == 0 && spec.Orchestration != nil && spec.Orchestration.AllowSpawn
	usesHands = hasExplicitHands || spec.Hands.Provider != providerNone
	return isMeta, usesHands
}

func (e *Engine) isMetaOrchestratorTask(t *store.Task) bool {
	isMeta, _ := e.classifyTask(t)
	return isMeta
}

func (e *Engine) taskUsesHands(t *store.Task) bool {
	_, usesHands := e.classifyTask(t)
	return usesHands
}

func (e *Engine) pollInterval() time.Duration {
	return max(time.Duration(e.cfg.PollIntervalSeconds*float64(time.Second)), 100*time.Millisecond)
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
		e.triggerReconcile()
	}
}

func (e *Engine) terminateHandsBestEffort(task *store.Task, hands *ClaimedHands) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	claimName := task.HandsClaimName
	if claimName == "" {
		claimName = "agy-hands-" + task.TaskID
	}
	claimNS := task.HandsNamespace
	if claimNS == "" {
		claimNS = e.cfg.SandboxNamespace
	}
	if hands != nil && hands.Terminate != nil {
		if err := hands.Terminate(cleanupCtx); err != nil {
			slog.Warn("failed terminating Hands sandbox", "task_id", task.TaskID, "claim", claimName, "error", err)
			e.addPendingCleanup(task)
		}
		return
	}
	if err := e.handsProvider.DeleteClaim(cleanupCtx, claimName, claimNS); err != nil {
		slog.Warn("failed deleting Hands claim", "task_id", task.TaskID, "claim", claimName, "error", err)
		e.addPendingCleanup(task)
	}
}

func (e *Engine) createBrainResources(
	ctx context.Context,
	task *store.Task,
	spec *v1alpha1.AgentProfileSpec,
	handsSandboxID string,
) (string, error) {
	brainName := "agy-brain-" + task.TaskID
	cmName := "task-cfg-" + task.TaskID

	packs, skillsManifest, err := e.taskSkillPacksAndManifest(task, spec)
	if err != nil {
		return "", err
	}
	policy := spec.Policy
	if strings.TrimSpace(policy) == "" && (skillsManifest == nil || skillsManifest.PolicyFrom == nil) {
		policyBytes, err := os.ReadFile(e.cfg.PolicyFile)
		if err != nil {
			return "", fmt.Errorf("read policy file %s: %w", e.cfg.PolicyFile, err)
		}
		policy = string(policyBytes)
	}

	isMeta := spec.Orchestration != nil && spec.Orchestration.AllowSpawn && task.Depth == 0
	var parentToken string
	if isMeta {
		var mintErr error
		parentToken, mintErr = e.MintParentToken(task.TaskID)
		if mintErr != nil {
			return "", mintErr
		}
	}
	brain := e.brainSettings(spec)
	brain.SkillPacks = packs
	brain.Depth = task.Depth
	brain.IsMetaOrchestrator = isMeta
	if isMeta {
		brain.MCPTokenSecretName = taskMCPTokenSecretName(task.TaskID)
	}

	workspaceDir := orDefault(spec.Hands.WorkspaceDir, e.cfg.SandboxWorkspaceDir)
	instruction := task.Prompt
	if spec.PromptTemplate != "" || spec.Hands.Provider != providerNone {
		instruction = renderPrompt(spec.PromptTemplate, task.Prompt, task.BranchPrefix, task.TaskID, workspaceDir)
	}
	jobManifest := BuildBrainJobWithSettings(e.cfg, brain, task.TaskID, brainName, cmName, instruction, task.TimeoutSeconds)

	var mcpCfg contract.MCPConfig
	switch {
	case isMeta:
		mcpCfg = BuildOrchestratorMCPConfig(e.cfg.OrchestratorURL)
	case spec.Hands.Provider == providerNone:
		mcpCfg = contract.MCPConfig{MCPServers: map[string]contract.MCPServer{}}
	default:
		mcpPort := spec.Hands.MCPPort
		if mcpPort == 0 {
			mcpPort = e.cfg.SandboxMCPPort
		}
		mcpCfg = BuildMCPConfig(
			e.cfg.SandboxRouterURL,
			handsSandboxID,
			orDefault(spec.Hands.Namespace, e.cfg.SandboxNamespace),
			mcpPort,
			orDefault(spec.Hands.MCPPath, e.cfg.SandboxMCPPath),
		)
	}

	createdJob, err := e.kubeClient.BatchV1().Jobs(e.cfg.OrchestratorNamespace).Create(
		ctx,
		jobManifest,
		metav1.CreateOptions{},
	)
	if err != nil {
		return "", fmt.Errorf("create brain job %s: %w", brainName, err)
	}

	if isMeta {
		// Create the Secret strictly before the ConfigMap so ClaimingHands recovery
		// can rely on Job + ConfigMap existence without requiring secrets:get RBAC.
		secretManifest := BuildTaskMCPTokenSecret(
			brain.MCPTokenSecretName,
			e.cfg.OrchestratorNamespace,
			task.TaskID,
			parentToken,
			createdJob,
		)
		if _, err := e.kubeClient.CoreV1().Secrets(e.cfg.OrchestratorNamespace).Create(
			ctx,
			secretManifest,
			metav1.CreateOptions{},
		); err != nil {
			return "", fmt.Errorf("create task mcp token secret %s: %w", brain.MCPTokenSecretName, err)
		}
	}

	cmManifest, err := BuildTaskConfigMapForTask(
		cmName,
		e.cfg.OrchestratorNamespace,
		task.TaskID,
		TaskConfigFiles{
			MCP:          mcpCfg,
			Policy:       policy,
			Capabilities: capabilitiesFor(spec),
			Skills:       skillsManifest,
			OutputSchema: spec.OutputSchema,
		},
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

// brainSettings merges a profile's Brain settings over orchestrator defaults.
func (e *Engine) brainSettings(spec *v1alpha1.AgentProfileSpec) BrainSettings {
	settings := DefaultBrainSettings(e.cfg)
	if spec.Brain.Image != "" {
		settings.Image = spec.Brain.Image
	}
	if spec.Brain.Model != "" {
		settings.Model = spec.Brain.Model
	}
	if spec.Brain.Effort != "" {
		settings.Effort = spec.Brain.Effort
	}
	// A profile that declares brain.auth gets exactly the credentials it names:
	// the orchestrator's default OAuth bundle is only used when the profile says
	// nothing about auth, so an API-key profile never receives OAuth state.
	if auth := spec.Brain.Auth; auth != nil {
		settings.OAuthSecretName = ""
		if auth.SecretMount != nil {
			settings.OAuthSecretName = strings.TrimSpace(auth.SecretMount.SecretName)
		}
		if auth.SecretEnvRef != nil {
			settings.EnvSecretName = strings.TrimSpace(auth.SecretEnvRef.SecretName)
		}
	}
	return settings
}

func (e *Engine) findBrainPod(ctx context.Context, taskID string) (*corev1.Pod, bool) {
	pods, err := e.kubeClient.CoreV1().Pods(e.cfg.OrchestratorNamespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("task-id=%s,role in (brain,orchestrator)", taskID),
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

func taskMCPTokenSecretName(taskID string) string {
	return "task-mcp-token-" + taskID
}

func (e *Engine) cleanupBrainResources(ctx context.Context, taskID string) bool {
	brainName := "agy-brain-" + taskID
	cmName := "task-cfg-" + taskID
	secretName := taskMCPTokenSecretName(taskID)
	propagation := metav1.DeletePropagationBackground
	allClean := true

	if err := e.kubeClient.BatchV1().Jobs(e.cfg.OrchestratorNamespace).Delete(
		ctx,
		brainName,
		metav1.DeleteOptions{PropagationPolicy: &propagation},
	); err != nil && !apierrors.IsNotFound(err) {
		slog.Warn("failed deleting Brain Job", "task_id", taskID, "job", brainName, "error", err)
		allClean = false
	}

	if err := e.kubeClient.CoreV1().ConfigMaps(e.cfg.OrchestratorNamespace).Delete(
		ctx,
		cmName,
		metav1.DeleteOptions{},
	); err != nil && !apierrors.IsNotFound(err) {
		slog.Warn("failed deleting ConfigMap", "task_id", taskID, "configmap", cmName, "error", err)
		allClean = false
	}

	if err := e.kubeClient.CoreV1().Secrets(e.cfg.OrchestratorNamespace).Delete(
		ctx,
		secretName,
		metav1.DeleteOptions{},
	); err != nil && !apierrors.IsNotFound(err) {
		slog.Warn("failed deleting task MCP Secret", "task_id", taskID, "secret", secretName, "error", err)
		allClean = false
	}

	return allClean
}

func (e *Engine) cleanupTaskResources(ctx context.Context, task *store.Task) bool {
	allClean := e.cleanupBrainResources(ctx, task.TaskID)

	if !e.taskUsesHands(task) {
		return allClean
	}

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
		allClean = false
	}

	return allClean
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
	if obj := parseJSONObject(trimmed); obj != nil {
		return obj
	}
	// Pod logs merge stdout and stderr, so a harness may print progress lines
	// before the structured result, which itself may be pretty-printed over
	// several lines. Accept the trailing JSON object: try each line that starts
	// with '{', from the last one backwards, as the start of an object running to
	// the end of the logs. The attempts are capped to bound the work on huge logs.
	if !strings.HasSuffix(trimmed, "}") {
		return nil
	}
	const maxCandidates = 64
	end := len(trimmed)
	for attempts := 0; attempts < maxCandidates; attempts++ {
		i := strings.LastIndex(trimmed[:end], "\n{")
		if i < 0 {
			return nil
		}
		if obj := parseJSONObject(strings.TrimSpace(trimmed[i+1:])); obj != nil {
			return obj
		}
		end = i
	}
	return nil
}

func parseJSONObject(s string) json.RawMessage {
	if !strings.HasPrefix(s, "{") || !strings.HasSuffix(s, "}") {
		return nil
	}
	if hasPostgresUnsafeJSONEscape(s) {
		return nil
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(s), &obj); err != nil {
		return nil
	}
	return json.RawMessage(s)
}

// hasPostgresUnsafeJSONEscape detects \u0000 and unpaired UTF-16 surrogates,
// which Go's json.Unmarshal accepts but PostgreSQL JSONB rejects.
func hasPostgresUnsafeJSONEscape(raw string) bool {
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' || i+1 >= len(raw) {
			continue
		}
		next := raw[i+1]
		if next == '\\' {
			i++
			continue
		}
		if (next == 'u' || next == 'U') && i+6 <= len(raw) {
			u, ok := parseHex4(raw[i+2 : i+6])
			if !ok {
				continue
			}
			if u == 0 || (u >= 0xDC00 && u <= 0xDFFF) {
				return true
			}
			if u >= 0xD800 && u <= 0xDBFF {
				if i+12 <= len(raw) && raw[i+6] == '\\' && (raw[i+7] == 'u' || raw[i+7] == 'U') {
					low, ok2 := parseHex4(raw[i+8 : i+12])
					if ok2 && low >= 0xDC00 && low <= 0xDFFF {
						i += 11
						continue
					}
				}
				return true
			}
			i += 5
		}
	}
	return false
}

func parseHex4(s string) (uint16, bool) {
	if len(s) != 4 {
		return 0, false
	}
	var v uint16
	for i := 0; i < 4; i++ {
		c := s[i]
		var nib uint16
		switch {
		case c >= '0' && c <= '9':
			nib = uint16(c - '0')
		case c >= 'a' && c <= 'f':
			nib = uint16(c-'a') + 10
		case c >= 'A' && c <= 'F':
			nib = uint16(c-'A') + 10
		default:
			return 0, false
		}
		v = (v << 4) | nib
	}
	return v, true
}

func sanitizeForPostgres(s string) string {
	valid := strings.ToValidUTF8(s, "\uFFFD")
	return strings.ReplaceAll(valid, "\x00", "")
}
