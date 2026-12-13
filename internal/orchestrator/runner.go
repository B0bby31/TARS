package orchestrator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const cleanupTimeout = 30 * time.Second

// ErrTaskTimeout indicates the Brain pod did not finish within the task timeout.
var ErrTaskTimeout = errors.New("brain job timed out")

// TaskResult is the outcome of a single orchestrated Brain + Hands task run.
type TaskResult struct {
	TaskID         string `json:"task_id"`
	HandsSandboxID string `json:"hands_sandbox_id"`
	BrainJobName   string `json:"brain_job_name"`
	Phase          string `json:"phase"`
	Logs           string `json:"logs"`
}

// TaskRunner executes an orchestrated task.
type TaskRunner interface {
	RunTask(ctx context.Context, prompt, branchPrefix string, timeoutSeconds *int) (*TaskResult, error)
}

// PodLogReader reads logs for a single container inside a pod.
type PodLogReader func(ctx context.Context, namespace, podName, container string) (string, error)

// RunnerOption customizes Runner behavior for testing.
type RunnerOption func(*Runner)

// WithSleep overrides the polling sleep function.
func WithSleep(fn func(context.Context, time.Duration) error) RunnerOption {
	return func(r *Runner) {
		if fn != nil {
			r.sleep = fn
		}
	}
}

// WithTaskIDGenerator overrides random task ID generation.
func WithTaskIDGenerator(fn func() (string, error)) RunnerOption {
	return func(r *Runner) {
		if fn != nil {
			r.genTaskID = fn
		}
	}
}

// WithPodLogReader overrides pod log retrieval.
func WithPodLogReader(fn PodLogReader) RunnerOption {
	return func(r *Runner) {
		if fn != nil {
			r.readPodLogs = fn
		}
	}
}

// WithNow overrides the clock used for deadline tracking.
func WithNow(fn func() time.Time) RunnerOption {
	return func(r *Runner) {
		if fn != nil {
			r.now = fn
		}
	}
}

// Runner manages per-task Brain Jobs, Hands Sandboxes, and ephemeral ConfigMaps.
type Runner struct {
	cfg           Config
	kubeClient    kubernetes.Interface
	handsProvider HandsProvider
	sleep         func(context.Context, time.Duration) error
	genTaskID     func() (string, error)
	readPodLogs   PodLogReader
	now           func() time.Time
}

// NewRunner constructs a Runner.
func NewRunner(cfg Config, kubeClient kubernetes.Interface, handsProvider HandsProvider, opts ...RunnerOption) *Runner {
	r := &Runner{
		cfg:           cfg,
		kubeClient:    kubeClient,
		handsProvider: handsProvider,
		sleep:         sleepWithContext,
		genTaskID:     randomTaskID,
		now:           time.Now,
	}
	r.readPodLogs = r.defaultReadPodLogs
	for _, opt := range opts {
		opt(r)
	}
	return r
}

func randomTaskID() (string, error) {
	var buf [4]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (r *Runner) defaultReadPodLogs(ctx context.Context, namespace, podName, container string) (string, error) {
	raw, err := r.kubeClient.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{
		Container: container,
	}).DoRaw(ctx)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// RunTask claims a Hands Sandbox, spawns a paired Brain Job + ownerReferenced ConfigMap,
// waits for completion, collects logs, and tears down resources.
func (r *Runner) RunTask(
	ctx context.Context,
	prompt string,
	branchPrefix string,
	timeoutSeconds *int,
) (*TaskResult, error) {
	taskID, err := r.genTaskID()
	if err != nil {
		return nil, fmt.Errorf("generate task id: %w", err)
	}
	if strings.TrimSpace(branchPrefix) == "" {
		branchPrefix = "feat"
	}

	effectiveTimeout := r.cfg.TaskTimeoutSeconds
	if timeoutSeconds != nil {
		effectiveTimeout = *timeoutSeconds
	}

	claimName := "agy-hands-" + taskID
	brainName := "agy-brain-" + taskID

	hands, err := r.handsProvider.Claim(ctx, ClaimRequest{
		Warmpool:      r.cfg.SandboxWarmpool,
		Namespace:     r.cfg.SandboxNamespace,
		ClaimName:     claimName,
		ReadyTimeout:  time.Duration(r.cfg.SandboxReadyTimeoutSeconds) * time.Second,
		ShutdownAfter: time.Duration(effectiveTimeout+r.cfg.SafetyTTLBufferSeconds) * time.Second,
	})
	if err != nil {
		return nil, err
	}

	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		r.CleanupBrainResources(cleanupCtx, taskID)
		if hands != nil && hands.Terminate != nil {
			if termErr := hands.Terminate(cleanupCtx); termErr != nil {
				slog.Warn("failed terminating Hands sandbox", "task_id", taskID, "claim", claimName, "error", termErr)
			}
		}
	}()

	slog.Info("task claimed hands sandbox",
		"task_id", taskID,
		"hands_sandbox_id", hands.SandboxID,
		"claim", claimName,
	)

	brainName, err = r.CreateBrainResources(ctx, taskID, hands.SandboxID, prompt, branchPrefix, effectiveTimeout)
	if err != nil {
		return nil, err
	}

	phase, logs, err := r.WaitForBrainPod(ctx, taskID, brainName, effectiveTimeout)
	if err != nil {
		return nil, err
	}

	return &TaskResult{
		TaskID:         taskID,
		HandsSandboxID: hands.SandboxID,
		BrainJobName:   brainName,
		Phase:          phase,
		Logs:           logs,
	}, nil
}

// CreateBrainResources creates the Brain batch/v1 Job and its ownerReferenced ConfigMap.
func (r *Runner) CreateBrainResources(
	ctx context.Context,
	taskID string,
	handsSandboxID string,
	prompt string,
	branchPrefix string,
	timeoutSeconds int,
) (string, error) {
	brainName := "agy-brain-" + taskID
	cmName := "task-cfg-" + taskID

	policyBytes, err := os.ReadFile(r.cfg.PolicyFile)
	if err != nil {
		return "", fmt.Errorf("read policy file %s: %w", r.cfg.PolicyFile, err)
	}

	instruction := BuildTaskInstruction(prompt, branchPrefix, taskID, r.cfg.SandboxWorkspaceDir)
	jobManifest := BuildBrainJob(r.cfg, taskID, brainName, cmName, instruction, timeoutSeconds)

	createdJob, err := r.kubeClient.BatchV1().Jobs(r.cfg.OrchestratorNamespace).Create(
		ctx,
		jobManifest,
		metav1.CreateOptions{},
	)
	if err != nil {
		return "", fmt.Errorf("create brain job %s: %w", brainName, err)
	}

	mcpCfg := BuildMCPConfig(
		r.cfg.SandboxRouterURL,
		handsSandboxID,
		r.cfg.SandboxNamespace,
		r.cfg.SandboxMCPPort,
		r.cfg.SandboxMCPPath,
	)
	cmManifest, err := BuildTaskConfigMap(
		cmName,
		r.cfg.OrchestratorNamespace,
		taskID,
		mcpCfg,
		string(policyBytes),
		createdJob,
	)
	if err != nil {
		return "", err
	}

	if _, err := r.kubeClient.CoreV1().ConfigMaps(r.cfg.OrchestratorNamespace).Create(
		ctx,
		cmManifest,
		metav1.CreateOptions{},
	); err != nil {
		return "", fmt.Errorf("create task configmap %s: %w", cmName, err)
	}

	return brainName, nil
}

// WaitForBrainPod polls until the Brain pod reaches Succeeded or Failed, then collects logs.
func (r *Runner) WaitForBrainPod(
	ctx context.Context,
	taskID string,
	brainName string,
	timeoutSeconds int,
) (string, string, error) {
	deadline := r.now().Add(time.Duration(timeoutSeconds) * time.Second)
	pollInterval := time.Duration(r.cfg.PollIntervalSeconds * float64(time.Second))
	labelSelector := fmt.Sprintf("task-id=%s,role=brain", taskID)

	for r.now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return "", "", err
		}

		pods, err := r.kubeClient.CoreV1().Pods(r.cfg.OrchestratorNamespace).List(ctx, metav1.ListOptions{
			LabelSelector: labelSelector,
		})
		if err != nil {
			return "", "", fmt.Errorf("list brain pods for %s: %w", taskID, err)
		}

		if len(pods.Items) > 0 {
			pod := pods.Items[0]
			switch pod.Status.Phase {
			case corev1.PodSucceeded, corev1.PodFailed:
				logs := r.readPodLogsWithFallback(ctx, &pod)
				return string(pod.Status.Phase), logs, nil
			}
		}

		if err := r.sleep(ctx, pollInterval); err != nil {
			return "", "", err
		}
	}

	return "", "", fmt.Errorf("%w: %s after %ds", ErrTaskTimeout, brainName, timeoutSeconds)
}

func (r *Runner) readPodLogsWithFallback(ctx context.Context, pod *corev1.Pod) string {
	ns := r.cfg.OrchestratorNamespace
	if logs, err := r.readPodLogs(ctx, ns, pod.Name, "agy"); err == nil {
		return logs
	} else {
		slog.Warn("could not read 'agy' logs; trying fallback", "pod", pod.Name, "error", err)
	}

	if seedLogs, err := r.readPodLogs(ctx, ns, pod.Name, "seed-home"); err == nil {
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

// CleanupBrainResources performs best-effort deletion of the Brain Job and per-task ConfigMap.
func (r *Runner) CleanupBrainResources(ctx context.Context, taskID string) {
	brainName := "agy-brain-" + taskID
	cmName := "task-cfg-" + taskID
	propagation := metav1.DeletePropagationBackground

	if err := r.kubeClient.BatchV1().Jobs(r.cfg.OrchestratorNamespace).Delete(
		ctx,
		brainName,
		metav1.DeleteOptions{PropagationPolicy: &propagation},
	); err != nil && !apierrors.IsNotFound(err) {
		slog.Warn("failed deleting Brain Job", "job", brainName, "error", err)
	}

	if err := r.kubeClient.CoreV1().ConfigMaps(r.cfg.OrchestratorNamespace).Delete(
		ctx,
		cmName,
		metav1.DeleteOptions{},
	); err != nil && !apierrors.IsNotFound(err) {
		slog.Warn("failed deleting ConfigMap", "configmap", cmName, "error", err)
	}
}
