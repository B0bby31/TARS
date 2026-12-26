package orchestrator

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"

	store "github.com/b0bby31/tars/internal/taskstore"
)

// Start runs the background worker pool, Kubernetes Job informer, reconciler loop,
// and periodic log-retention pruner until ctx is cancelled.
func (e *Engine) Start(ctx context.Context) {
	e.recoverOnStartup(ctx)

	var wg sync.WaitGroup
	workers := max(e.partitionLimit(false)+e.partitionLimit(true), 2)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case taskID := <-e.queueCh:
					e.processQueuedTask(ctx, taskID)
				}
			}
		}()
	}

	factory := informers.NewSharedInformerFactoryWithOptions(
		e.kubeClient,
		30*time.Second,
		informers.WithNamespace(e.cfg.OrchestratorNamespace),
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.LabelSelector = "app.kubernetes.io/managed-by=" + ManagedByLabel
		}),
	)
	jobInformer := factory.Batch().V1().Jobs().Informer()
	_, _ = jobInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		UpdateFunc: func(_, _ any) { e.triggerReconcile() },
		DeleteFunc: func(_ any) { e.triggerReconcile() },
	})

	factory.Start(ctx.Done())
	factory.WaitForCacheSync(ctx.Done())

	reconcileTicker := time.NewTicker(e.pollInterval())
	defer reconcileTicker.Stop()

	pruneTicker := time.NewTicker(1 * time.Hour)
	defer pruneTicker.Stop()

	e.pruneLogsBestEffort(ctx)

	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			e.shutdownCascades()
			return
		case <-e.reconcileCh:
			if err := e.ReconcileOnce(ctx); err != nil {
				e.metrics.ReconcilerErrorsTotal.Inc()
				slog.Warn("reconciler pass failed", "error", err)
			}
		case <-reconcileTicker.C:
			if err := e.ReconcileOnce(ctx); err != nil {
				e.metrics.ReconcilerErrorsTotal.Inc()
				slog.Warn("reconciler pass failed", "error", err)
			}
		case <-pruneTicker.C:
			e.pruneLogsBestEffort(ctx)
		}
	}
}

func (e *Engine) pruneLogsBestEffort(ctx context.Context) {
	cutoff := e.now().UTC().AddDate(0, 0, -e.cfg.LogRetentionDays)
	if pruned, err := e.store.PruneExpiredLogs(ctx, cutoff); err != nil {
		e.metrics.ReconcilerErrorsTotal.Inc()
		slog.Warn("failed pruning expired logs", "error", err)
	} else if pruned > 0 {
		slog.Info("pruned expired task logs", "count", pruned, "cutoff", cutoff)
	}
}

func (e *Engine) recoverOnStartup(ctx context.Context) {
	active, err := e.store.ListActiveTasks(ctx)
	if err != nil {
		e.metrics.ReconcilerErrorsTotal.Inc()
		slog.Warn("startup recovery failed listing active tasks", "error", err)
		return
	}

	for _, task := range active {
		switch task.Status {
		case store.StatusQueued:
			if !e.enqueueTask(task.TaskID) {
				slog.Warn("startup recovery queue full; will re-enqueue during reconcile", "task_id", task.TaskID)
			}

		case store.StatusClaimingHands:
			e.recoverClaimingHandsTask(ctx, task)
		}
	}

	if err := e.ReconcileOnce(ctx); err != nil {
		e.metrics.ReconcilerErrorsTotal.Inc()
		slog.Warn("startup reconcile failed", "error", err)
	}
}

func (e *Engine) recoverClaimingHandsTask(ctx context.Context, task *store.Task) {
	lock := e.taskLock(task.TaskID)
	lock.Lock()
	defer lock.Unlock()

	latest, err := e.store.GetTask(ctx, task.TaskID)
	if err != nil || latest.Status != store.StatusClaimingHands {
		return
	}

	brainName := "agy-brain-" + latest.TaskID
	cmName := "task-cfg-" + latest.TaskID

	job, jobErr := e.kubeClient.BatchV1().Jobs(e.cfg.OrchestratorNamespace).Get(ctx, brainName, metav1.GetOptions{})
	if jobErr != nil && !apierrors.IsNotFound(jobErr) {
		slog.Warn("recover ClaimingHands failed querying Job", "task_id", latest.TaskID, "error", jobErr)
		return
	}
	_, cmErr := e.kubeClient.CoreV1().ConfigMaps(e.cfg.OrchestratorNamespace).Get(ctx, cmName, metav1.GetOptions{})
	if cmErr != nil && !apierrors.IsNotFound(cmErr) {
		slog.Warn("recover ClaimingHands failed querying ConfigMap", "task_id", latest.TaskID, "error", cmErr)
		return
	}

	// createBrainResources creates Job -> Secret (for meta-orchestrators) -> ConfigMap
	// in strict order, so seeing both Job and ConfigMap proves the Secret already exists
	// without requiring secrets:get RBAC. If the ConfigMap is missing, cleanup deletes Job,
	// Secret, and ConfigMap best-effort and marks the task Failed.
	if jobErr == nil && cmErr == nil {
		runningAt := job.CreationTimestamp.Time.UTC()
		if runningAt.IsZero() {
			runningAt = e.now().UTC()
		}
		if _, err := e.store.MarkRunning(ctx, latest.TaskID, latest.HandsSandboxID, brainName, runningAt); err != nil {
			slog.Warn("recovery failed transitioning ClaimingHands to Running", "task_id", latest.TaskID, "error", err)
		}
		return
	}

	cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	if !e.cleanupTaskResources(cleanupCtx, latest) {
		e.addPendingCleanup(latest)
	}
	e.failBeforeRunning(latest, "orchestrator recovered incomplete hands claim")
}

// ReconcileOnce reconciles active tasks in TaskStore against live Kubernetes Jobs,
// Pods, and Hands claims, and sweeps failed/orphaned terminal cleanups.
func (e *Engine) ReconcileOnce(ctx context.Context) error {
	e.retryPendingCleanups(ctx)

	active, err := e.store.ListActiveTasks(ctx)
	if err != nil {
		return fmt.Errorf("list active tasks: %w", err)
	}

	activeIDs := make(map[string]bool, len(active))
	metaByID := make(map[string]bool, len(active))
	var activeJobs, activeClaims, inFlightWorkers, inFlightOrchestrators int
	for _, task := range active {
		activeIDs[task.TaskID] = true
		isMeta, taskUsesHands := e.classifyTask(task)
		metaByID[task.TaskID] = isMeta
		switch task.Status {
		case store.StatusClaimingHands:
			if taskUsesHands {
				activeClaims++
			}
			if isMeta {
				inFlightOrchestrators++
			} else {
				inFlightWorkers++
			}
		case store.StatusRunning:
			activeJobs++
			if taskUsesHands {
				activeClaims++
			}
			if isMeta {
				inFlightOrchestrators++
			} else {
				inFlightWorkers++
			}
		}
	}
	e.metrics.ActiveBrainJobs.Set(float64(activeJobs))
	e.metrics.ActiveHandsClaims.Set(float64(activeClaims))

	terminatedInPass := make(map[string]store.TaskStatus)
	terminalParentStatus := make(map[string]store.TaskStatus)
	for _, task := range active {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if task.ParentTaskID != nil {
			parentID := *task.ParentTaskID
			parentTermStatus, hasParentTerm := terminatedInPass[parentID]
			if !hasParentTerm && !activeIDs[parentID] {
				if cached, cachedOK := terminalParentStatus[parentID]; cachedOK {
					parentTermStatus = cached
				} else if parent, pErr := e.store.GetTask(ctx, parentID); pErr == nil && parent.Status.IsTerminal() {
					parentTermStatus = parent.Status
					terminalParentStatus[parentID] = parentTermStatus
				} else {
					terminalParentStatus[parentID] = ""
				}
			}
			if parentTermStatus.IsTerminal() {
				if task.Status == store.StatusRunning {
					if childTerm, rErr := e.reconcileRunningTaskLocked(ctx, task, true); rErr == nil && childTerm.IsTerminal() {
						continue
					}
				}
				e.dispatchChildCancel(task.TaskID, "parent task "+string(parentTermStatus))
				continue
			}
		}
		switch task.Status {
		case store.StatusQueued:
			if !e.hasActiveWorker(task.TaskID) && !e.isQueued(task.TaskID) {
				isMeta := metaByID[task.TaskID]
				inFlight := &inFlightWorkers
				if isMeta {
					inFlight = &inFlightOrchestrators
				}
				if *inFlight < e.partitionLimit(isMeta) && e.enqueueTask(task.TaskID) {
					*inFlight++
				}
			}
		case store.StatusClaimingHands:
			if !e.hasActiveWorker(task.TaskID) {
				e.recoverClaimingHandsTask(ctx, task)
			}
		case store.StatusRunning:
			termStatus, err := e.reconcileRunningTask(ctx, task)
			if err != nil {
				e.metrics.ReconcilerErrorsTotal.Inc()
				slog.Warn("reconcile task failed", "task_id", task.TaskID, "error", err)
			} else if termStatus.IsTerminal() {
				terminatedInPass[task.TaskID] = termStatus
			}
		}
	}

	e.sweepTerminalJobs(ctx, activeIDs)
	return nil
}

func (e *Engine) retryPendingCleanups(ctx context.Context) {
	for _, task := range e.listPendingCleanup() {
		if ctx.Err() != nil {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		ok := e.cleanupTaskResources(cleanupCtx, task)
		cancel()
		if ok {
			e.clearPendingCleanup(task.TaskID)
		}
	}
}

func (e *Engine) sweepTerminalJobs(ctx context.Context, activeIDs map[string]bool) {
	jobs, err := e.kubeClient.BatchV1().Jobs(e.cfg.OrchestratorNamespace).List(ctx, metav1.ListOptions{
		LabelSelector: "app.kubernetes.io/managed-by=" + ManagedByLabel,
	})
	if err != nil {
		return
	}
	for _, job := range jobs.Items {
		if ctx.Err() != nil {
			return
		}
		taskID := job.Labels["task-id"]
		if taskID == "" || activeIDs[taskID] {
			continue
		}
		task, err := e.store.GetTask(ctx, taskID)
		if err != nil || !task.Status.IsTerminal() {
			continue
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		if !e.cleanupTaskResources(cleanupCtx, task) {
			e.addPendingCleanup(task)
		}
		cancel()
	}
}

func (e *Engine) reconcileRunningTask(ctx context.Context, task *store.Task) (store.TaskStatus, error) {
	termStatus, err := e.reconcileRunningTaskLocked(ctx, task, false)
	if err != nil {
		return "", err
	}
	if termStatus.IsTerminal() {
		e.dispatchCascadeCancel(task.TaskID, "parent task "+string(termStatus))
	}
	return termStatus, nil
}

func (e *Engine) reconcileRunningTaskLocked(ctx context.Context, task *store.Task, onlyCompleted bool) (store.TaskStatus, error) {
	lock := e.taskLock(task.TaskID)
	lock.Lock()
	defer lock.Unlock()

	latest, err := e.store.GetTask(ctx, task.TaskID)
	if err != nil || latest.Status != store.StatusRunning {
		return "", err
	}

	jobName := latest.BrainJobName
	if jobName == "" {
		jobName = "agy-brain-" + latest.TaskID
	}

	job, jobErr := e.kubeClient.BatchV1().Jobs(e.cfg.OrchestratorNamespace).Get(ctx, jobName, metav1.GetOptions{})
	if jobErr != nil && !apierrors.IsNotFound(jobErr) {
		return "", fmt.Errorf("get brain job %s: %w", jobName, jobErr)
	}
	jobMissing := apierrors.IsNotFound(jobErr)

	pods, podsErr := e.kubeClient.CoreV1().Pods(e.cfg.OrchestratorNamespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("task-id=%s,role in (brain,orchestrator)", latest.TaskID),
	})
	if podsErr != nil {
		return "", fmt.Errorf("list brain pods for %s: %w", latest.TaskID, podsErr)
	}

	if len(pods.Items) > 0 {
		pod := pods.Items[0]
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			logs := e.readPodLogsWithFallback(ctx, &pod)
			termStatus := store.StatusSucceeded
			errMsg := ""
			if pod.Status.Phase == corev1.PodFailed {
				switch {
				case jobHasDeadlineExceeded(job):
					termStatus = store.StatusTimedOut
					errMsg = "brain job exceeded activeDeadlineSeconds"
				case e.taskDeadlinePassed(latest):
					// The harness enforces AGY_PRINT_TIMEOUT (= timeout_seconds) itself and
					// exits non-zero before activeDeadlineSeconds (timeout + buffer) fires.
					termStatus = store.StatusTimedOut
					errMsg = e.timeoutMessage(latest)
				default:
					termStatus = store.StatusFailed
					errMsg = "brain pod failed"
				}
			}
			return e.finishRunningTask(ctx, latest, termStatus, errMsg, &logs), nil
		}
	}

	if !jobMissing && job != nil {
		if jobHasDeadlineExceeded(job) {
			logs := e.bestEffortPodLogs(ctx, pods.Items)
			return e.finishRunningTask(ctx, latest, store.StatusTimedOut, "brain job exceeded activeDeadlineSeconds", logs), nil
		}
		if jobHasCondition(job, batchv1.JobFailed) {
			logs := e.bestEffortPodLogs(ctx, pods.Items)
			if e.taskDeadlinePassed(latest) {
				return e.finishRunningTask(ctx, latest, store.StatusTimedOut, e.timeoutMessage(latest), logs), nil
			}
			return e.finishRunningTask(ctx, latest, store.StatusFailed, "brain job failed", logs), nil
		}
		if jobHasCondition(job, batchv1.JobComplete) {
			logs := e.bestEffortPodLogs(ctx, pods.Items)
			return e.finishRunningTask(ctx, latest, store.StatusSucceeded, "", logs), nil
		}
	}

	if onlyCompleted {
		return "", nil
	}

	if jobMissing && len(pods.Items) == 0 {
		return e.finishRunningTask(
			ctx,
			latest,
			store.StatusFailed,
			"brain job missing before logs could be archived (deleted externally or expired by TTL)",
			nil,
		), nil
	}

	if e.taskDeadlinePassed(latest) {
		logs := e.bestEffortPodLogs(ctx, pods.Items)
		return e.finishRunningTask(ctx, latest, store.StatusTimedOut, e.timeoutMessage(latest), logs), nil
	}

	return "", nil
}

// taskDeadlinePassed reports whether the task has exceeded timeout_seconds,
// measured from when the Brain was launched (running_at), falling back to
// started_at for rows written before running_at existed.
func (e *Engine) taskDeadlinePassed(task *store.Task) bool {
	deadlineStart := task.StartedAt
	if task.RunningAt != nil {
		deadlineStart = task.RunningAt
	}
	if deadlineStart == nil {
		return false
	}
	deadline := deadlineStart.Add(time.Duration(task.TimeoutSeconds) * time.Second)
	return e.now().UTC().After(deadline)
}

func (e *Engine) timeoutMessage(task *store.Task) string {
	return fmt.Sprintf("%s after %ds", ErrTaskTimeout.Error(), task.TimeoutSeconds)
}

func (e *Engine) bestEffortPodLogs(ctx context.Context, pods []corev1.Pod) *string {
	if len(pods) == 0 {
		return nil
	}
	logs := e.readPodLogsWithFallback(ctx, &pods[0])
	return &logs
}

func (e *Engine) finishRunningTask(
	ctx context.Context,
	task *store.Task,
	status store.TaskStatus,
	errMsg string,
	logs *string,
) store.TaskStatus {
	var cleanLogs *string
	var resultJSON []byte
	if logs != nil {
		sanitized := sanitizeForPostgres(*logs)
		cleanLogs = &sanitized
		if status == store.StatusSucceeded {
			resultJSON = extractResultJSON(sanitized)
		}
	}
	if status == store.StatusSucceeded {
		status, errMsg, resultJSON = e.enforceOutputSchema(task, status, errMsg, resultJSON)
	}
	cleanErrMsg := sanitizeForPostgres(errMsg)

	finishedAt := e.now().UTC()
	ok, err := e.store.MarkTerminal(ctx, task.TaskID, status, finishedAt, cleanErrMsg, resultJSON, cleanLogs)
	if err != nil && (cleanLogs != nil || len(resultJSON) > 0) {
		e.metrics.ReconcilerErrorsTotal.Inc()
		slog.Warn("failed persisting terminal task with logs/json; retrying without logs and result_json",
			"task_id", task.TaskID,
			"status", status,
			"error", err,
		)
		note := sanitizeForPostgres(strings.TrimSpace(cleanErrMsg + " (log archiving failed: " + err.Error() + ")"))
		ok, err = e.store.MarkTerminal(ctx, task.TaskID, status, finishedAt, note, nil, nil)
	}
	if err != nil {
		e.metrics.ReconcilerErrorsTotal.Inc()
		slog.Warn("failed persisting terminal task status", "task_id", task.TaskID, "status", status, "error", err)
		return ""
	}
	if ok {
		e.observeTerminalMetrics(task, status, finishedAt)
		e.triggerReconcile()
	}

	cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	if !e.cleanupTaskResources(cleanupCtx, task) {
		e.addPendingCleanup(task)
	}
	if ok {
		return status
	}
	return ""
}

func jobHasCondition(job *batchv1.Job, condType batchv1.JobConditionType) bool {
	if job == nil {
		return false
	}
	for _, c := range job.Status.Conditions {
		if c.Type == condType && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func jobHasDeadlineExceeded(job *batchv1.Job) bool {
	if job == nil {
		return false
	}
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobFailed && c.Status == corev1.ConditionTrue && c.Reason == "DeadlineExceeded" {
			return true
		}
	}
	return false
}

// enforceOutputSchema validates a successful task's result against its
// profile's outputSchema. Profiles with a schema promise validated
// result_json, so a missing or non-conforming result fails the task; the
// Brain's output stays available in the archived logs.
func (e *Engine) enforceOutputSchema(
	task *store.Task,
	status store.TaskStatus,
	errMsg string,
	resultJSON []byte,
) (store.TaskStatus, string, []byte) {
	spec, err := e.taskProfile(task)
	if err != nil {
		// Fail closed: without the profile we cannot tell whether a schema applies,
		// and a corrupted snapshot must not turn into an unvalidated success.
		slog.Warn("cannot load task profile for output validation", "task_id", task.TaskID, "error", err)
		return store.StatusFailed, "cannot validate result: " + err.Error(), nil
	}
	if len(spec.OutputSchema) == 0 {
		return status, errMsg, resultJSON
	}
	if len(resultJSON) == 0 {
		return store.StatusFailed, "brain output contains no JSON object, but the profile requires output matching its outputSchema", nil
	}
	if err := validateResult(spec.OutputSchema, resultJSON); err != nil {
		return store.StatusFailed, "result_json does not match the profile's outputSchema: " + err.Error(), nil
	}
	return status, errMsg, resultJSON
}
