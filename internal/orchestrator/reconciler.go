package orchestrator

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"

	"github.com/b0bby31/tars/internal/store"
)

// Start runs the background worker pool, Kubernetes Job informer, reconciler loop,
// and periodic log-retention pruner until ctx is cancelled.
func (e *Engine) Start(ctx context.Context) {
	e.recoverOnStartup(ctx)

	var wg sync.WaitGroup
	for i := 0; i < e.cfg.MaxConcurrentTasks; i++ {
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

	pollInterval := time.Duration(e.cfg.PollIntervalSeconds * float64(time.Second))
	if pollInterval < 100*time.Millisecond {
		pollInterval = 100 * time.Millisecond
	}
	reconcileTicker := time.NewTicker(pollInterval)
	defer reconcileTicker.Stop()

	pruneTicker := time.NewTicker(1 * time.Hour)
	defer pruneTicker.Stop()

	e.pruneLogsBestEffort(ctx)

	for {
		select {
		case <-ctx.Done():
			wg.Wait()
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
			select {
			case e.queueCh <- task.TaskID:
			default:
				slog.Warn("startup recovery queue full; skipping task", "task_id", task.TaskID)
			}

		case store.StatusClaimingHands:
			brainName := "agy-brain-" + task.TaskID
			_, jobErr := e.kubeClient.BatchV1().Jobs(e.cfg.OrchestratorNamespace).Get(ctx, brainName, metav1.GetOptions{})
			if jobErr == nil {
				if _, err := e.store.MarkRunning(ctx, task.TaskID, task.HandsSandboxID, brainName); err != nil {
					slog.Warn("startup recovery failed transitioning ClaimingHands to Running", "task_id", task.TaskID, "error", err)
				}
				continue
			}

			claimName := task.HandsClaimName
			if claimName == "" {
				claimName = "agy-hands-" + task.TaskID
			}
			claimNS := task.HandsNamespace
			if claimNS == "" {
				claimNS = e.cfg.SandboxNamespace
			}
			_ = e.handsProvider.DeleteClaim(ctx, claimName, claimNS)
			e.failBeforeRunning(task, "orchestrator restarted during hands claim")
		}
	}

	if err := e.ReconcileOnce(ctx); err != nil {
		e.metrics.ReconcilerErrorsTotal.Inc()
		slog.Warn("startup reconcile failed", "error", err)
	}
}

// ReconcileOnce reconciles active tasks in TaskStore against live Kubernetes Jobs,
// Pods, and Hands claims.
func (e *Engine) ReconcileOnce(ctx context.Context) error {
	active, err := e.store.ListActiveTasks(ctx)
	if err != nil {
		return fmt.Errorf("list active tasks: %w", err)
	}

	var activeJobs, activeClaims int
	for _, task := range active {
		switch task.Status {
		case store.StatusClaimingHands:
			activeClaims++
		case store.StatusRunning:
			activeJobs++
			activeClaims++
		}
	}
	e.metrics.ActiveBrainJobs.Set(float64(activeJobs))
	e.metrics.ActiveHandsClaims.Set(float64(activeClaims))

	for _, task := range active {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if task.Status != store.StatusRunning {
			continue
		}
		if err := e.reconcileRunningTask(ctx, task); err != nil {
			e.metrics.ReconcilerErrorsTotal.Inc()
			slog.Warn("reconcile task failed", "task_id", task.TaskID, "error", err)
		}
	}
	return nil
}

func (e *Engine) reconcileRunningTask(ctx context.Context, task *store.Task) error {
	lock := e.taskLock(task.TaskID)
	lock.Lock()
	defer lock.Unlock()

	latest, err := e.store.GetTask(ctx, task.TaskID)
	if err != nil || latest.Status != store.StatusRunning {
		return err
	}

	jobName := latest.BrainJobName
	if jobName == "" {
		jobName = "agy-brain-" + latest.TaskID
	}

	job, jobErr := e.kubeClient.BatchV1().Jobs(e.cfg.OrchestratorNamespace).Get(ctx, jobName, metav1.GetOptions{})
	if jobErr != nil && !apierrors.IsNotFound(jobErr) {
		return fmt.Errorf("get brain job %s: %w", jobName, jobErr)
	}
	jobMissing := apierrors.IsNotFound(jobErr)

	pods, podsErr := e.kubeClient.CoreV1().Pods(e.cfg.OrchestratorNamespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("task-id=%s,role=brain", latest.TaskID),
	})
	if podsErr != nil {
		return fmt.Errorf("list brain pods for %s: %w", latest.TaskID, podsErr)
	}

	if len(pods.Items) > 0 {
		pod := pods.Items[0]
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			logs := e.readPodLogsWithFallback(ctx, &pod)
			termStatus := store.StatusSucceeded
			errMsg := ""
			if pod.Status.Phase == corev1.PodFailed {
				if jobHasDeadlineExceeded(job) {
					termStatus = store.StatusTimedOut
					errMsg = "brain job exceeded activeDeadlineSeconds"
				} else {
					termStatus = store.StatusFailed
					errMsg = "brain pod failed"
				}
			}
			e.finishRunningTask(ctx, latest, termStatus, errMsg, &logs)
			return nil
		}
	}

	if !jobMissing && job != nil {
		if jobHasDeadlineExceeded(job) {
			logs := e.bestEffortPodLogs(ctx, pods.Items)
			e.finishRunningTask(ctx, latest, store.StatusTimedOut, "brain job exceeded activeDeadlineSeconds", logs)
			return nil
		}
		if jobHasCondition(job, batchv1.JobFailed) {
			logs := e.bestEffortPodLogs(ctx, pods.Items)
			e.finishRunningTask(ctx, latest, store.StatusFailed, "brain job failed", logs)
			return nil
		}
		if jobHasCondition(job, batchv1.JobComplete) {
			logs := e.bestEffortPodLogs(ctx, pods.Items)
			e.finishRunningTask(ctx, latest, store.StatusSucceeded, "", logs)
			return nil
		}
	}

	if jobMissing && len(pods.Items) == 0 {
		e.finishRunningTask(ctx, latest, store.StatusFailed, "brain job missing", nil)
		return nil
	}

	if latest.StartedAt != nil {
		deadline := latest.StartedAt.Add(time.Duration(latest.TimeoutSeconds) * time.Second)
		if e.now().UTC().After(deadline) {
			logs := e.bestEffortPodLogs(ctx, pods.Items)
			e.finishRunningTask(ctx, latest, store.StatusTimedOut, fmt.Sprintf("%s after %ds", ErrTaskTimeout.Error(), latest.TimeoutSeconds), logs)
			return nil
		}
	}

	return nil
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
) {
	var resultJSON []byte
	if status == store.StatusSucceeded && logs != nil {
		resultJSON = extractResultJSON(*logs)
	}

	finishedAt := e.now().UTC()
	ok, err := e.store.MarkTerminal(ctx, task.TaskID, status, finishedAt, errMsg, resultJSON, logs)
	if err != nil {
		e.metrics.ReconcilerErrorsTotal.Inc()
		slog.Warn("failed persisting terminal task status", "task_id", task.TaskID, "status", status, "error", err)
		return
	}
	if ok {
		e.observeTerminalMetrics(task, status, finishedAt)
	}

	cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	e.cleanupTaskResources(cleanupCtx, task)
	e.cleanupTaskLock(task.TaskID)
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
