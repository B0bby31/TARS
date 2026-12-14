package orchestrator

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/agent-sandbox/clients/go/sandbox"
)

// ClaimRequest describes a Hands sandbox claim to provision for a task.
type ClaimRequest struct {
	Warmpool      string
	Namespace     string
	ClaimName     string
	ReadyTimeout  time.Duration
	ShutdownAfter time.Duration
}

// ClaimedHands represents an active claimed Hands sandbox and its cleanup callback.
type ClaimedHands struct {
	SandboxID string
	// ReadOnly reports whether the claimed sandbox's hands container runs with
	// HANDS_READ_ONLY=true. It is false when that cannot be verified.
	ReadOnly  bool
	Terminate func(ctx context.Context) error
}

// HandsProvider abstracts claiming and deleting isolated Hands sandboxes.
type HandsProvider interface {
	Claim(ctx context.Context, req ClaimRequest) (*ClaimedHands, error)
	DeleteClaim(ctx context.Context, claimName, namespace string) error
}

// AgentSandboxProvider claims and deletes Sandboxes via sigs.k8s.io/agent-sandbox/clients/go/sandbox.
type AgentSandboxProvider struct {
	k8sHelper *sandbox.K8sHelper
	routerURL string
	mcpPort   int
}

// NewAgentSandboxProvider creates an AgentSandboxProvider backed by restConfig.
func NewAgentSandboxProvider(restConfig *rest.Config, routerURL string, mcpPort int) (*AgentSandboxProvider, error) {
	helper, err := sandbox.NewK8sHelper(restConfig, logr.Discard())
	if err != nil {
		return nil, fmt.Errorf("create agent-sandbox k8s helper: %w", err)
	}
	return &AgentSandboxProvider{
		k8sHelper: helper,
		routerURL: routerURL,
		mcpPort:   mcpPort,
	}, nil
}

// Claim creates a SandboxClaim from req.Warmpool, waits until it is Ready, and returns
// the resolved Sandbox name along with a Terminate callback.
func (p *AgentSandboxProvider) Claim(ctx context.Context, req ClaimRequest) (*ClaimedHands, error) {
	client, err := sandbox.NewClient(ctx, sandbox.Options{
		Namespace:  req.Namespace,
		APIURL:     p.routerURL,
		ServerPort: p.mcpPort,
		K8sHelper:  p.k8sHelper,
		Quiet:      true,
	})
	if err != nil {
		return nil, fmt.Errorf("create sandbox client: %w", err)
	}

	sb, err := client.CreateSandbox(
		ctx,
		req.Warmpool,
		req.Namespace,
		sandbox.WithClaimName(req.ClaimName),
		sandbox.WithShutdownAfter(req.ShutdownAfter),
		sandbox.WithSandboxReadyTimeout(req.ReadyTimeout),
	)
	if err != nil {
		// Named claims are caller-owned in the SDK; perform best-effort cleanup if creation failed.
		if req.ClaimName != "" {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			_ = client.DeleteSandbox(cleanupCtx, req.ClaimName, req.Namespace)
			cancel()
		}
		return nil, fmt.Errorf("claim sandbox %s/%s: %w", req.Namespace, req.ClaimName, err)
	}

	readOnly, err := p.sandboxReadOnly(ctx, req.Namespace, sb.SandboxName())
	if err != nil {
		// Fail closed: callers treat unverifiable sandboxes as writable.
		slog.Warn("could not verify Hands read-only mode", "sandbox", sb.SandboxName(), "error", err)
	}

	return &ClaimedHands{
		SandboxID: sb.SandboxName(),
		ReadOnly:  readOnly,
		Terminate: sb.Close,
	}, nil
}

// sandboxReadOnly inspects the claimed Sandbox's pod template for
// HANDS_READ_ONLY on the hands container. Only an explicit literal env value
// counts; values from envFrom/valueFrom cannot be verified and count as false.
func (p *AgentSandboxProvider) sandboxReadOnly(ctx context.Context, namespace, name string) (bool, error) {
	sb, err := p.k8sHelper.AgentsClient.Sandboxes(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return false, fmt.Errorf("get sandbox %s/%s: %w", namespace, name, err)
	}
	return handsReadOnly(sb.Spec.PodTemplate.Spec.Containers), nil
}

// handsReadOnly reports whether the "hands" container (or the only container)
// sets HANDS_READ_ONLY to a true value.
func handsReadOnly(containers []corev1.Container) bool {
	for _, c := range containers {
		if c.Name != "hands" && len(containers) > 1 {
			continue
		}
		// Kubernetes applies the last entry when a name repeats (e.g. after a
		// kustomize patch appends one), so only the final HANDS_READ_ONLY counts.
		readOnly := false
		for _, env := range c.Env {
			if env.Name != "HANDS_READ_ONLY" {
				continue
			}
			readOnly = false
			if env.ValueFrom == nil {
				switch strings.ToLower(strings.TrimSpace(env.Value)) {
				case "true", "1", "yes":
					readOnly = true
				}
			}
		}
		if readOnly {
			return true
		}
	}
	return false
}

// DeleteClaim deletes a SandboxClaim by name in namespace, ignoring NotFound errors.
// Used by the reconciler and cancel paths when the original Sandbox handle is gone.
func (p *AgentSandboxProvider) DeleteClaim(ctx context.Context, claimName, namespace string) error {
	if claimName == "" {
		return nil
	}
	err := p.k8sHelper.ExtensionsClient.SandboxClaims(namespace).Delete(ctx, claimName, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete sandboxclaim %s/%s: %w", namespace, claimName, err)
	}
	return nil
}
