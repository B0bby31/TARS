// Package kube is the Kubernetes runtime: one SandboxClaim per session, in
// a namespace of sandboxes whose pods attach back by pod identity.
package kube

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/acplink"
	"github.com/b0bby31/tars/internal/attach"
	"github.com/b0bby31/tars/internal/relay"
	"github.com/b0bby31/tars/internal/resulttool"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/api"
)

var (
	claimGVR   = schema.GroupVersionResource{Group: "extensions.agents.x-k8s.io", Version: "v1beta1", Resource: "sandboxclaims"}
	sandboxGVR = schema.GroupVersionResource{Group: "agents.x-k8s.io", Version: "v1beta1", Resource: "sandboxes"}
	poolGVR    = schema.GroupVersionResource{Group: "extensions.agents.x-k8s.io", Version: "v1beta1", Resource: "sandboxwarmpools"}
)

const (
	// LabelSession marks a claim as a session's, by a hash of the session
	// id; the id itself may not be a valid label value.
	LabelSession = "tars.io/session"
	// AnnotationSession holds the session id as given.
	AnnotationSession = "tars.io/session-id"

	// AudienceAttach and AudienceWorkspace are the audiences of the two
	// projected service account tokens in a sandbox pod: the Brain's, for
	// attaching its relay, and Hands', for fetching the repository token.
	// A token minted for one is refused for the other.
	AudienceAttach    = "tars-attach"
	AudienceWorkspace = "tars-workspace-token"

	// WorkspaceTokenPath is served on the internal port.
	WorkspaceTokenPath = "/internal/workspace-token"

	// Paths inside the Brain container, fixed by the sandbox template.
	WorkspaceDir = "/workspace"
	RunnerPath   = "/usr/local/bin/tars-brain-runner"
	ResultSocket = "/tmp/tars-result.sock"
	// HandsURL is Hands as the Brain sees it: the same pod's localhost.
	HandsURL = "http://localhost:8000/mcp"

	podNameKey = "authentication.kubernetes.io/pod-name"
)

// Sessions is what the runtime needs from the engine and its store.
type Sessions interface {
	GetSession(ctx context.Context, sessionID string) (*store.Session, error)
	// Annotate merges keys into Session.runtime.
	Annotate(ctx context.Context, sessionID string, runtime map[string]any) error
}

// Runtime implements engine.Runtime and attach.Backend on Kubernetes.
type Runtime struct {
	Client  kubernetes.Interface
	Dynamic dynamic.Interface
	// Namespace is where sandboxes live.
	Namespace string
	Sessions  Sessions
	// Sandboxes says how a profile's sandbox is built.
	Sandboxes func(profile string) (Sandbox, bool)
	// WorkspaceSecrets maps a workspaceId to the Secret, in SecretNamespace,
	// whose "token" key is its repository token.
	WorkspaceSecrets map[string]string
	SecretNamespace  string
	// Grace is how long after a session's lifetime limit its sandbox is
	// shut down regardless. Zero means ten minutes.
	Grace   time.Duration
	Version string
	Logger  *slog.Logger
}

// Sandbox is the part of a profile the runtime acts on.
type Sandbox struct {
	// WarmPool is the SandboxWarmPool sessions of the profile claim from.
	WarmPool string
	// Hands is false for a profile with no Hands container.
	Hands bool
	// SessionMeta is the profile's _meta for ACP session/new.
	SessionMeta string
}

var _ attach.Backend = (*Runtime)(nil)

func (r *Runtime) log() *slog.Logger {
	if r.Logger != nil {
		return r.Logger
	}
	return slog.Default()
}

func sessionHash(sessionID string) string {
	sum := sha256.Sum256([]byte(sessionID))
	return hex.EncodeToString(sum[:16])
}

// ClaimName derives a claim's name from a session id: what of the id is
// usable in a name, and a hash that keeps two ids apart.
func ClaimName(sessionID string) string {
	var b strings.Builder
	for _, c := range strings.ToLower(sessionID) {
		if b.Len() >= 24 {
			break
		}
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			b.WriteRune(c)
		}
	}
	name := "tars-sess-"
	if b.Len() > 0 {
		name += b.String() + "-"
	}
	return name + sessionHash(sessionID)[:12]
}

func (r *Runtime) claims() dynamic.ResourceInterface {
	return r.Dynamic.Resource(claimGVR).Namespace(r.Namespace)
}

// Provision implements engine.Runtime: it creates the session's claim. The
// sandbox's relay reaches the engine later, through the attach listener.
func (r *Runtime) Provision(ctx context.Context, s *store.Session) error {
	sandbox, ok := r.Sandboxes(s.Profile)
	if !ok || sandbox.WarmPool == "" {
		return fmt.Errorf("profile %q has no sandbox pool", s.Profile)
	}
	name := ClaimName(s.ID)
	spec := map[string]any{"warmPoolRef": map[string]any{"name": sandbox.WarmPool}}
	if s.ExpiresAt != nil {
		grace := r.Grace
		if grace <= 0 {
			grace = 10 * time.Minute
		}
		spec["lifecycle"] = map[string]any{"shutdownTime": s.ExpiresAt.Add(grace).UTC().Format(time.RFC3339)}
	}
	claim := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": claimGVR.GroupVersion().String(),
		"kind":       "SandboxClaim",
		"metadata": map[string]any{
			"name":        name,
			"namespace":   r.Namespace,
			"labels":      map[string]any{LabelSession: sessionHash(s.ID)},
			"annotations": map[string]any{AnnotationSession: s.ID},
		},
		"spec": spec,
	}}
	_, err := r.claims().Create(ctx, claim, metav1.CreateOptions{})
	switch {
	case apierrors.IsAlreadyExists(err):
		// The session had a sandbox before; if it was suspended, it runs
		// again, with the volumes it kept.
		if err := r.operate(ctx, s.ID, modeRunning); err != nil {
			return err
		}
	case err != nil:
		return fmt.Errorf("create sandbox claim: %w", err)
	}
	return r.Sessions.Annotate(ctx, s.ID, map[string]any{"sandboxNamespace": r.Namespace, "sandboxClaimName": name})
}

// A Sandbox's operating modes.
const (
	modeRunning   = "Running"
	modeSuspended = "Suspended"
)

// operate sets the operating mode of the sandbox bound to a session's
// claim. A session without a claim, or whose claim is not bound yet, has no
// sandbox to set it on.
func (r *Runtime) operate(ctx context.Context, sessionID, mode string) error {
	claim, err := r.claims().Get(ctx, ClaimName(sessionID), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read sandbox claim: %w", err)
	}
	name, _, _ := unstructured.NestedString(claim.Object, "status", "sandbox", "name")
	if name == "" {
		return nil
	}
	patch, _ := json.Marshal(map[string]any{"spec": map[string]any{"operatingMode": mode}})
	_, err = r.Dynamic.Resource(sandboxGVR).Namespace(r.Namespace).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("set sandbox %s to %s: %w", name, mode, err)
	}
	return nil
}

// Suspend implements engine.Suspender: the sandbox's pod is terminated,
// and the sandbox, its claim and its volume claims stay. What is on an
// emptyDir is gone; a profile hibernates only when its template keeps the
// workspace and the harness's sessions on volume claim templates.
func (r *Runtime) Suspend(ctx context.Context, sessionID string) error {
	return r.operate(ctx, sessionID, modeSuspended)
}

// Release implements engine.Runtime: deleting the claim deletes the sandbox
// and its volumes.
func (r *Runtime) Release(ctx context.Context, sessionID string) error {
	err := r.claims().Delete(ctx, ClaimName(sessionID), metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete sandbox claim: %w", err)
	}
	return nil
}

// pod authenticates a request as a sandbox pod: its bearer token must be a
// service account token for the given audience, bound to a pod in the
// sandbox namespace. It returns the pod's name.
func (r *Runtime) pod(ctx context.Context, req *http.Request, audience string) (string, error) {
	token, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	if !ok || token == "" {
		return "", errors.New("no credential")
	}
	review, err := r.Client.AuthenticationV1().TokenReviews().Create(ctx, &authnv1.TokenReview{
		Spec: authnv1.TokenReviewSpec{Token: token, Audiences: []string{audience}},
	}, metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("token review: %w", err)
	}
	st := review.Status
	if !st.Authenticated {
		return "", fmt.Errorf("the token was not accepted: %s", st.Error)
	}
	// An API server that does not know the audience answers with its own.
	found := false
	for _, a := range st.Audiences {
		found = found || a == audience
	}
	if !found {
		return "", fmt.Errorf("the token is not for audience %q", audience)
	}
	if !strings.HasPrefix(st.User.Username, "system:serviceaccount:"+r.Namespace+":") {
		return "", fmt.Errorf("%q is not a service account of namespace %s", st.User.Username, r.Namespace)
	}
	pods := st.User.Extra[podNameKey]
	if len(pods) != 1 || pods[0] == "" {
		return "", errors.New("the token is not bound to a pod")
	}
	return pods[0], nil
}

// Authenticate implements attach.Backend: a relay is its pod.
func (r *Runtime) Authenticate(req *http.Request) (attach.Identity, error) {
	ctx, cancel := context.WithTimeout(req.Context(), 15*time.Second)
	defer cancel()
	pod, err := r.pod(ctx, req, AudienceAttach)
	return attach.Identity(pod), err
}

// sandboxOf returns the name of the Sandbox a pod belongs to.
func (r *Runtime) sandboxOf(ctx context.Context, podName string) (string, error) {
	pod, err := r.Client.CoreV1().Pods(r.Namespace).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	for _, owner := range pod.OwnerReferences {
		if owner.Kind == "Sandbox" {
			return owner.Name, nil
		}
	}
	return "", fmt.Errorf("pod %s belongs to no sandbox", podName)
}

// sessionOf returns the session whose claim is bound to the pod's sandbox,
// or "" when the sandbox is not claimed by a session.
func (r *Runtime) sessionOf(ctx context.Context, podName string) (string, error) {
	id, _, err := r.bound(ctx, podName)
	return id, err
}

// bound is sessionOf, with the name of the pod's sandbox.
func (r *Runtime) bound(ctx context.Context, podName string) (sessionID, sandbox string, err error) {
	sandbox, err = r.sandboxOf(ctx, podName)
	if err != nil {
		return "", "", err
	}
	id, err := r.claimedBy(ctx, sandbox)
	return id, sandbox, err
}

func (r *Runtime) claimedBy(ctx context.Context, sandbox string) (string, error) {
	list, err := r.claims().List(ctx, metav1.ListOptions{LabelSelector: LabelSession})
	if err != nil {
		return "", err
	}
	for _, claim := range list.Items {
		bound, _, _ := unstructured.NestedString(claim.Object, "status", "sandbox", "name")
		if bound == sandbox {
			if id := claim.GetAnnotations()[AnnotationSession]; id != "" && claim.GetDeletionTimestamp() == nil {
				return id, nil
			}
		}
	}
	return "", nil
}

// Session implements attach.Backend: it waits until the relay's sandbox is
// bound to a session's claim.
func (r *Runtime) Session(ctx context.Context, who attach.Identity) (string, error) {
	wait := 500 * time.Millisecond
	for {
		id, sandbox, err := r.bound(ctx, string(who))
		switch {
		case apierrors.IsNotFound(err):
			return "", fmt.Errorf("pod %s is gone", who)
		case err != nil && ctx.Err() == nil:
			r.log().Warn("resolve sandbox pod", "pod", string(who), "error", err)
		case id != "":
			_ = r.Sessions.Annotate(ctx, id, map[string]any{"sandboxName": sandbox, "sandboxPod": string(who)})
			return id, nil
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(wait):
		}
		// A warm pod may wait for hours; it need not be asked about often.
		if wait < 3*time.Second {
			wait += 500 * time.Millisecond
		}
	}
}

// Setup implements attach.Backend.
func (r *Runtime) Setup(ctx context.Context, sessionID string) (attach.Setup, error) {
	s, err := r.Sessions.GetSession(ctx, sessionID)
	if err != nil {
		return attach.Setup{}, err
	}
	if s.Status == api.SessionStatusClosed || s.Status == api.SessionStatusError {
		return attach.Setup{}, fmt.Errorf("session %s is over", sessionID)
	}
	sandbox, _ := r.Sandboxes(s.Profile)
	var profile struct {
		OutputSchema json.RawMessage `json:"outputSchema"`
	}
	_ = json.Unmarshal(s.ProfileSnapshot, &profile)

	out := attach.Setup{ACP: acplink.Setup{Cwd: WorkspaceDir, ClientVersion: r.Version}}
	if sandbox.SessionMeta != "" {
		out.ACP.Meta = json.RawMessage(sandbox.SessionMeta)
	}
	if sandbox.Hands {
		out.ACP.MCPServers = append(out.ACP.MCPServers, acp.MCPServer{Type: "http", Name: "hands", URL: HandsURL})
	}
	if len(profile.OutputSchema) > 0 && string(profile.OutputSchema) != "null" {
		out.ACP.MCPServers = append(out.ACP.MCPServers, acp.MCPServer{
			Name: resulttool.ServerName, Command: RunnerPath, Args: []string{"result-tool"},
			Env: []acp.NameValue{
				{Name: resulttool.EnvSchema, Value: string(profile.OutputSchema)},
				{Name: resulttool.EnvSocket, Value: ResultSocket},
			},
		})
	}
	if w := s.Workspace; w != nil && sandbox.Hands {
		out.Start = relay.Start{Repository: w.Location, Ref: w.Ref, Branch: w.BranchName}
	}
	return out, nil
}

// Caller names the session whose Hands sent a request on the internal
// port: the pod behind its token, the sandbox of that pod, the claim that
// binds it. It fails for a pod that belongs to no live session.
func (r *Runtime) Caller(ctx context.Context, req *http.Request) (string, error) {
	pod, err := r.pod(ctx, req, AudienceWorkspace)
	if err != nil {
		return "", err
	}
	sessionID, err := r.sessionOf(ctx, pod)
	if err != nil {
		return "", err
	}
	if sessionID == "" {
		return "", errors.New("this sandbox belongs to no session")
	}
	return sessionID, nil
}

// WorkspaceToken serves the repository token of the calling pod's session,
// to Hands and only once for each pod the session's sandbox runs in: a
// sandbox that was suspended comes back as a new pod with an empty home.
// It belongs on the internal port.
func (r *Runtime) WorkspaceToken(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), 30*time.Second)
	defer cancel()
	refuse := func(status int, why string, err error) {
		r.log().Warn("workspace token refused", "reason", why, "error", err)
		http.Error(w, why, status)
	}
	pod, err := r.pod(ctx, req, AudienceWorkspace)
	if err != nil {
		refuse(http.StatusUnauthorized, "unauthorized", err)
		return
	}
	sessionID, err := r.sessionOf(ctx, pod)
	if err != nil || sessionID == "" {
		refuse(http.StatusForbidden, "this sandbox belongs to no session", err)
		return
	}
	s, err := r.Sessions.GetSession(ctx, sessionID)
	if err != nil || s.Workspace == nil {
		refuse(http.StatusNotFound, "the session has no workspace", err)
		return
	}
	if s.Status == api.SessionStatusClosed || s.Status == api.SessionStatusError {
		refuse(http.StatusForbidden, "the session is over", nil)
		return
	}
	uid, err := r.podUID(ctx, pod)
	if err != nil {
		refuse(http.StatusForbidden, "the pod is gone", err)
		return
	}
	if was := s.Runtime["workspaceTokenIssuedTo"]; was != nil {
		again, err := r.successor(ctx, pod, uid, was, s.Runtime["workspaceTokenIssuedToUID"])
		if err != nil || !again {
			refuse(http.StatusForbidden, "the token was already issued", err)
			return
		}
	}
	token := ""
	if name := r.WorkspaceSecrets[s.Workspace.WorkspaceID]; name != "" {
		secret, err := r.Client.CoreV1().Secrets(r.SecretNamespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			refuse(http.StatusInternalServerError, "the repository token is unavailable", err)
			return
		}
		token = strings.TrimSpace(string(secret.Data["token"]))
	}
	// Recorded before it is sent: a token issued twice is worse than one
	// lost with a failed response.
	if err := r.Sessions.Annotate(ctx, sessionID, map[string]any{"workspaceTokenIssuedTo": pod, "workspaceTokenIssuedToUID": uid}); err != nil {
		refuse(http.StatusInternalServerError, "could not record the issue", err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(map[string]string{"token": token})
}

func (r *Runtime) podUID(ctx context.Context, name string) (string, error) {
	pod, err := r.Client.CoreV1().Pods(r.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	return string(pod.UID), nil
}

// successor reports whether a pod may have the token that went to another
// before: it is a different pod, and the one that had the token is gone.
// Without both pods' UIDs nothing tells them apart, and the answer is no.
func (r *Runtime) successor(ctx context.Context, pod, uid string, wasPod, wasUID any) (bool, error) {
	before, _ := wasUID.(string)
	if before == "" || uid == "" || before == uid {
		return false, nil
	}
	if name, _ := wasPod.(string); name != pod {
		_, err := r.Client.CoreV1().Pods(r.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err == nil {
			return false, nil
		}
		if !apierrors.IsNotFound(err) {
			return false, err
		}
	}
	return true, nil
}

// Logs returns the logs of a session's sandbox pod, its containers one
// after another, each line prefixed with its container. follow streams the
// Brain's only.
func (r *Runtime) Logs(ctx context.Context, sessionID string, tail *int64, follow bool) (io.ReadCloser, error) {
	s, err := r.Sessions.GetSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	podName, _ := s.Runtime["sandboxPod"].(string)
	if podName == "" {
		return io.NopCloser(strings.NewReader("")), nil
	}
	pod, err := r.Client.CoreV1().Pods(r.Namespace).Get(ctx, podName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return io.NopCloser(strings.NewReader("")), nil
	}
	if err != nil {
		return nil, err
	}
	var containers []string
	for _, c := range pod.Spec.Containers {
		if !follow || c.Name == "brain" {
			containers = append(containers, c.Name)
		}
	}
	pr, pw := io.Pipe()
	go func() {
		for _, name := range containers {
			stream, err := r.Client.CoreV1().Pods(r.Namespace).GetLogs(podName, &corev1.PodLogOptions{
				Container: name, TailLines: tail, Follow: follow,
			}).Stream(ctx)
			if err != nil {
				continue // a container that has not started has no logs
			}
			err = prefixLines(pw, stream, name+": ")
			stream.Close()
			if err != nil {
				pw.CloseWithError(err)
				return
			}
		}
		pw.Close()
	}()
	return pr, nil
}

// prefixLines copies src to dst with prefix before every line.
func prefixLines(dst io.Writer, src io.Reader, prefix string) error {
	buf := make([]byte, 32<<10)
	start := true
	for {
		n, err := src.Read(buf)
		for _, chunk := range strings.SplitAfter(string(buf[:n]), "\n") {
			if chunk == "" {
				continue
			}
			if start {
				chunk = prefix + chunk
			}
			start = strings.HasSuffix(chunk, "\n")
			if _, werr := io.WriteString(dst, chunk); werr != nil {
				return werr
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// Reconcile deletes claims whose session is over or unknown. Sessions that
// lost their sandbox are noticed by the engine, through the link.
func (r *Runtime) Reconcile(ctx context.Context) error {
	list, err := r.claims().List(ctx, metav1.ListOptions{LabelSelector: LabelSession})
	if err != nil {
		return err
	}
	for _, claim := range list.Items {
		id := claim.GetAnnotations()[AnnotationSession]
		// A claim just created may be ahead of its session's commit.
		if time.Since(claim.GetCreationTimestamp().Time) < time.Minute {
			continue
		}
		s, err := r.Sessions.GetSession(ctx, id)
		over := errors.Is(err, store.ErrNotFound) ||
			(err == nil && (s.Status == api.SessionStatusClosed || s.Status == api.SessionStatusError))
		if err != nil && !over {
			return err
		}
		if over {
			r.log().Info("deleting a sandbox claim with no live session", "claim", claim.GetName(), "session", id)
			if err := r.claims().Delete(ctx, claim.GetName(), metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	return nil
}

// Run reconciles now and then until ctx is done. With leading set, only
// while it says this replica is the one to do so.
func (r *Runtime) Run(ctx context.Context, every time.Duration, leading func() bool) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		if leading == nil || leading() {
			if err := r.Reconcile(ctx); err != nil && ctx.Err() == nil {
				r.log().Warn("reconcile sandbox claims", "error", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// PoolExists reports whether a warm pool is there to claim from.
func (r *Runtime) PoolExists(ctx context.Context, name string) (bool, error) {
	_, err := r.Dynamic.Resource(poolGVR).Namespace(r.Namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	return err == nil, err
}
