package orchestrator

import (
	"context"
	"fmt"
	"time"

	"github.com/go-logr/logr"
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

	return &ClaimedHands{
		SandboxID: sb.SandboxName(),
		Terminate: sb.Close,
	}, nil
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
