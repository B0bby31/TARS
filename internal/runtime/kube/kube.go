// Package kube is the Kubernetes runtime: one SandboxClaim per session, in
// a namespace of sandboxes whose pods attach back by pod identity.
package kube

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"path"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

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
	"github.com/b0bby31/tars/internal/harness"
	"github.com/b0bby31/tars/internal/relay"
	"github.com/b0bby31/tars/internal/resulttool"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/api"
	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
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

	// WorkspaceTokenPath, HarnessCredentialPath, and SessionBundlePath are
	// served on the internal port.
	WorkspaceTokenPath    = "/internal/workspace-token"
	HarnessCredentialPath = "/internal/harness-credential"
	SessionBundlePath     = "/internal/session-bundle"

	// HarnessSecretPrefix prefixes per-harness credential Secrets in SecretNamespace.
	HarnessSecretPrefix = "tars-harness-cred-"

	// Paths inside the Brain container, fixed by the sandbox template.
	WorkspaceDir = "/workspace"
	RunnerPath   = "/usr/local/bin/tars-brain-runner"
	ResultSocket = "/tmp/tars-result.sock"
	// HandsURL is Hands as the Brain sees it: the same pod's localhost.
	HandsURL = "http://localhost:8000/mcp"

	// DefaultServiceAccount is the service account of sandbox pods.
	DefaultServiceAccount = "tars-sandbox"

	podNameKey = "authentication.kubernetes.io/pod-name"
	podUIDKey  = "authentication.kubernetes.io/pod-uid"

	// Session.runtime keys naming the pod that has the repository token.
	issuedTo    = "workspaceTokenIssuedTo"
	issuedToUID = "workspaceTokenIssuedToUID"

	// Session.runtime keys naming the pod that has the harness credential.
	credIssuedTo    = "harnessCredIssuedTo"
	credIssuedToUID = "harnessCredIssuedToUID"
)

// Sessions is what the runtime needs from the engine and its store.
type Sessions interface {
	GetSession(ctx context.Context, sessionID string) (*store.Session, error)
	// Annotate merges keys into Session.runtime.
	Annotate(ctx context.Context, sessionID string, runtime map[string]any) error
	// AnnotateIf does the same, as one step with a check: every key of
	// expect must hold that value in Session.runtime, nil meaning the key is
	// absent. It reports whether the keys were merged.
	AnnotateIf(ctx context.Context, sessionID string, expect, runtime map[string]any) (bool, error)
}

// Expected reports whether runtime holds what expect says, as AnnotateIf
// defines it.
func Expected(runtime, expect map[string]any) bool {
	for k, want := range expect {
		if !reflect.DeepEqual(runtime[k], want) {
			return false
		}
	}
	return true
}

// Runtime implements engine.Runtime and attach.Backend on Kubernetes.
type Runtime struct {
	Client  kubernetes.Interface
	Dynamic dynamic.Interface
	// Namespace is where sandboxes live.
	Namespace string
	// ServiceAccount is the one sandbox pods run as; a token of any other
	// is refused. Empty means DefaultServiceAccount.
	ServiceAccount string
	Sessions       Sessions
	// Sandboxes says how a profile's sandbox is built.
	Sandboxes func(profile string) (Sandbox, bool)
	// WorkspaceSecrets maps a workspaceId to the Secret, in SecretNamespace,
	// whose "token" key is its repository token.
	WorkspaceSecrets map[string]string
	SecretNamespace  string
	// HarnessCredential, when set, resolves the credential for harnessName.
	// When nil, the runtime reads Secret tars-harness-cred-<harnessName> in
	// SecretNamespace.
	HarnessCredential func(ctx context.Context, harnessName string) (*harness.Credential, error)
	// SkillPackFiles, when set, resolves ConfigMap-backed files for packName.
	SkillPackFiles func(ctx context.Context, packName string) (map[string][]byte, error)
	// Grace is how long after a session's lifetime limit its sandbox is
	// shut down regardless. Zero means ten minutes.
	Grace   time.Duration
	Version string
	Logger  *slog.Logger

	// logs opens a container's log; nil means the API server's. Tests
	// replace it.
	logs func(ctx context.Context, pod string, opts *corev1.PodLogOptions) (io.ReadCloser, error)
}

// Sandbox is the part of a profile the runtime acts on.
type Sandbox struct {
	// WarmPool is the SandboxWarmPool sessions of the profile claim from.
	WarmPool string
	// Hands is false for a profile with no Hands container.
	Hands bool
	// Policy is the profile's harness-agnostic standing instructions.
	Policy string
	// PolicyFrom loads policy from a SkillPack when Policy is empty.
	PolicyFrom *v1alpha1.PolicyFromRef
	// Skills lists SkillPack entries staged into the Brain on claim.
	Skills []v1alpha1.SkillRef
	// Capabilities are the profile's harness-agnostic tool restrictions.
	Capabilities v1alpha1.ProfileCapabilities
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
		// Delete: at that time the claim goes too, not only its sandbox,
		// even if no orchestrator is there to delete it.
		spec["lifecycle"] = map[string]any{
			"shutdownTime":   s.ExpiresAt.Add(grace).UTC().Format(time.RFC3339),
			"shutdownPolicy": "Delete",
		}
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
// token of the sandboxes' service account for the given audience, bound to
// a pod that lives in the sandbox namespace. A token outlives its pod, and
// a pod's name may be given to another, so the pod is the one the token
// names only when the UIDs agree. An error that wraps attach.ErrUnavailable
// is not about the token: the API server could not be asked.
func (r *Runtime) pod(ctx context.Context, req *http.Request, audience string) (*corev1.Pod, error) {
	token, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	if !ok || token == "" {
		return nil, errors.New("no credential")
	}
	review, err := r.Client.AuthenticationV1().TokenReviews().Create(ctx, &authnv1.TokenReview{
		Spec: authnv1.TokenReviewSpec{Token: token, Audiences: []string{audience}},
	}, metav1.CreateOptions{})
	if err != nil {
		return nil, unavailable(fmt.Errorf("token review: %w", err))
	}
	st := review.Status
	if !st.Authenticated {
		return nil, fmt.Errorf("the token was not accepted: %s", st.Error)
	}
	// An API server that does not know the audience answers with its own.
	found := false
	for _, a := range st.Audiences {
		found = found || a == audience
	}
	if !found {
		return nil, fmt.Errorf("the token is not for audience %q", audience)
	}
	account := r.ServiceAccount
	if account == "" {
		account = DefaultServiceAccount
	}
	if st.User.Username != "system:serviceaccount:"+r.Namespace+":"+account {
		return nil, fmt.Errorf("%q is not the sandboxes' service account %s/%s", st.User.Username, r.Namespace, account)
	}
	names, uids := st.User.Extra[podNameKey], st.User.Extra[podUIDKey]
	if len(names) != 1 || names[0] == "" || len(uids) != 1 || uids[0] == "" {
		return nil, errors.New("the token is not bound to a pod")
	}
	pod, err := r.Client.CoreV1().Pods(r.Namespace).Get(ctx, names[0], metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("the token's pod: %w", err)
	}
	if err != nil {
		return nil, unavailable(fmt.Errorf("the token's pod: %w", err))
	}
	if string(pod.UID) != uids[0] {
		return nil, fmt.Errorf("the token is of an earlier pod named %s", names[0])
	}
	return pod, nil
}

// unavailable marks an error as the API server's, or the store's: whoever
// asked may ask again.
func unavailable(err error) error { return fmt.Errorf("%w: %w", attach.ErrUnavailable, err) }

// Authenticate implements attach.Backend: a relay is its pod.
func (r *Runtime) Authenticate(req *http.Request) (attach.Identity, error) {
	ctx, cancel := context.WithTimeout(req.Context(), 15*time.Second)
	defer cancel()
	pod, err := r.pod(ctx, req, AudienceAttach)
	if err != nil {
		return "", err
	}
	return attach.Identity(pod.Name), nil
}

// owningSandbox returns the name of the Sandbox a pod belongs to: the one that
// controls it. Any other owner reference is one anybody who may write pods
// could have set.
func owningSandbox(pod *corev1.Pod) (string, error) {
	for _, owner := range pod.OwnerReferences {
		group, _, _ := strings.Cut(owner.APIVersion, "/")
		if owner.Kind == "Sandbox" && group == sandboxGVR.Group && owner.Controller != nil && *owner.Controller {
			return owner.Name, nil
		}
	}
	return "", fmt.Errorf("pod %s belongs to no sandbox", pod.Name)
}

// sessionOf returns the session whose claim is bound to the pod's sandbox,
// or "" when the sandbox is not claimed by a session.
func (r *Runtime) sessionOf(ctx context.Context, pod *corev1.Pod) (string, error) {
	sandbox, err := owningSandbox(pod)
	if err != nil {
		return "", err
	}
	return r.claimedBy(ctx, sandbox)
}

// bound is sessionOf for a pod known by name, with the name of its sandbox.
func (r *Runtime) bound(ctx context.Context, podName string) (sessionID, sandbox string, err error) {
	pod, err := r.Client.CoreV1().Pods(r.Namespace).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		return "", "", err
	}
	if sandbox, err = owningSandbox(pod); err != nil {
		return "", "", err
	}
	id, err := r.claimedBy(ctx, sandbox)
	return id, sandbox, err
}

func (r *Runtime) claimedBy(ctx context.Context, sandbox string) (string, error) {
	list, err := r.claims().List(ctx, metav1.ListOptions{LabelSelector: LabelSession})
	if err != nil {
		return "", unavailable(fmt.Errorf("list sandbox claims: %w", err))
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
	// Without its profile a session's agent would start with none of the
	// profile's restrictions; the relay asks again.
	sandbox, ok := r.Sandboxes(s.Profile)
	if !ok {
		return attach.Setup{}, fmt.Errorf("profile %q of session %s is not known", s.Profile, sessionID)
	}
	var profile struct {
		OutputSchema json.RawMessage `json:"outputSchema"`
	}
	_ = json.Unmarshal(s.ProfileSnapshot, &profile)

	out := attach.Setup{
		Start: relay.Start{Harness: s.Harness, Model: s.Model},
		ACP:   acplink.Setup{Cwd: WorkspaceDir, ClientVersion: r.Version, Model: s.Model},
	}
	bundle := harness.SessionBundle{
		Profile:      s.Profile,
		Policy:       sandbox.Policy,
		Capabilities: resolvedCapabilities(sandbox),
	}
	if meta := harness.BuildSessionMeta(s.Harness, bundle); len(meta) > 0 {
		out.ACP.Meta = meta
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
		out.Start.Repository = w.Location
		out.Start.Ref = w.Ref
		out.Start.Branch = w.BranchName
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
	// later is no refusal: what was asked could not be looked up, and Hands
	// asks again.
	later := func(err error) {
		w.Header().Set("Retry-After", attach.RetryAfter)
		refuse(http.StatusServiceUnavailable, "unavailable", err)
	}
	pod, err := r.pod(ctx, req, AudienceWorkspace)
	if errors.Is(err, attach.ErrUnavailable) {
		later(err)
		return
	}
	if err != nil {
		refuse(http.StatusUnauthorized, "unauthorized", err)
		return
	}
	sessionID, err := r.sessionOf(ctx, pod)
	if errors.Is(err, attach.ErrUnavailable) {
		later(err)
		return
	}
	if err != nil || sessionID == "" {
		refuse(http.StatusForbidden, "this sandbox belongs to no session", err)
		return
	}
	s, err := r.Sessions.GetSession(ctx, sessionID)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		later(err)
		return
	}
	if err != nil || s.Workspace == nil {
		refuse(http.StatusNotFound, "the session has no workspace", err)
		return
	}
	if s.Status == api.SessionStatusClosed || s.Status == api.SessionStatusError {
		refuse(http.StatusForbidden, "the session is over", nil)
		return
	}
	had := map[string]any{issuedTo: s.Runtime[issuedTo], issuedToUID: s.Runtime[issuedToUID]}
	if had[issuedTo] != nil {
		again, leaving, err := r.successor(ctx, pod, had[issuedTo], had[issuedToUID])
		if err != nil {
			later(err) // the pod that has the token could not be looked up
			return
		}
		if leaving {
			// Not a refusal: Hands asks again until the pod before it is gone.
			w.Header().Set("Retry-After", "2")
			refuse(http.StatusServiceUnavailable, "the pod that has the token is still terminating", nil)
			return
		}
		if !again {
			refuse(http.StatusForbidden, "the token was already issued", nil)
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
	// lost with a failed response. And recorded only if nobody else was
	// given it since the session was read, on this replica or another.
	issued, err := r.Sessions.AnnotateIf(ctx, sessionID, had, map[string]any{issuedTo: pod.Name, issuedToUID: string(pod.UID)})
	if err != nil {
		refuse(http.StatusInternalServerError, "could not record the issue", err)
		return
	}
	if !issued {
		refuse(http.StatusForbidden, "the token was already issued", nil)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(map[string]string{"token": token})
}

// ServeHarnessCredential serves only the calling session's chosen harness
// credential to the Brain container, at most once per pod UID.
func (r *Runtime) ServeHarnessCredential(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), 30*time.Second)
	defer cancel()
	refuse := func(status int, why string, err error) {
		r.log().Warn("harness credential refused", "reason", why, "error", err)
		http.Error(w, why, status)
	}
	later := func(err error) {
		w.Header().Set("Retry-After", attach.RetryAfter)
		refuse(http.StatusServiceUnavailable, "unavailable", err)
	}
	pod, err := r.pod(ctx, req, AudienceAttach)
	if errors.Is(err, attach.ErrUnavailable) {
		later(err)
		return
	}
	if err != nil {
		refuse(http.StatusUnauthorized, "unauthorized", err)
		return
	}
	sessionID, err := r.sessionOf(ctx, pod)
	if errors.Is(err, attach.ErrUnavailable) {
		later(err)
		return
	}
	if err != nil || sessionID == "" {
		refuse(http.StatusForbidden, "this sandbox belongs to no session", err)
		return
	}
	s, err := r.Sessions.GetSession(ctx, sessionID)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		later(err)
		return
	}
	if err != nil || s.Status == api.SessionStatusClosed || s.Status == api.SessionStatusError {
		refuse(http.StatusForbidden, "the session is over", err)
		return
	}
	if s.Harness == "" {
		refuse(http.StatusNotFound, "the session has no harness", nil)
		return
	}
	had := map[string]any{credIssuedTo: s.Runtime[credIssuedTo], credIssuedToUID: s.Runtime[credIssuedToUID]}
	if had[credIssuedTo] != nil {
		again, leaving, err := r.successor(ctx, pod, had[credIssuedTo], had[credIssuedToUID])
		if err != nil {
			later(err)
			return
		}
		if leaving {
			w.Header().Set("Retry-After", "2")
			refuse(http.StatusServiceUnavailable, "the pod that has the credential is still terminating", nil)
			return
		}
		if !again {
			refuse(http.StatusForbidden, "the credential was already issued", nil)
			return
		}
	}
	cred, err := r.loadHarnessCredential(ctx, s.Harness)
	if errors.Is(err, store.ErrNotFound) || apierrors.IsNotFound(err) {
		refuse(http.StatusNotFound, "no credential is stored for this harness", nil)
		return
	}
	if err != nil {
		refuse(http.StatusInternalServerError, "the harness credential is unavailable", nil)
		return
	}
	if cred.Harness == "" {
		cred.Harness = s.Harness
	}
	issued, err := r.Sessions.AnnotateIf(ctx, sessionID, had, map[string]any{credIssuedTo: pod.Name, credIssuedToUID: string(pod.UID)})
	if err != nil {
		refuse(http.StatusInternalServerError, "could not record the issue", err)
		return
	}
	if !issued {
		refuse(http.StatusForbidden, "the credential was already issued", nil)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(cred)
}

func (r *Runtime) loadHarnessCredential(ctx context.Context, harnessName string) (*harness.Credential, error) {
	if r.HarnessCredential != nil {
		return r.HarnessCredential(ctx, harnessName)
	}
	secret, err := r.Client.CoreV1().Secrets(r.SecretNamespace).Get(ctx, HarnessSecretPrefix+harnessName, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if raw, ok := secret.Data["credential.json"]; ok && len(raw) > 0 {
		var cred harness.Credential
		if err := json.Unmarshal(raw, &cred); err != nil {
			return nil, fmt.Errorf("decode credential.json: %w", err)
		}
		if cred.Harness == "" {
			cred.Harness = harnessName
		}
		return &cred, nil
	}
	if bundle, ok := secret.Data["oauth-seed.tar.gz"]; ok && len(bundle) > 0 {
		return &harness.Credential{Harness: harnessName, OAuthBundle: bundle}, nil
	}
	env := make(map[string]string, len(secret.Data))
	for k, v := range secret.Data {
		env[k] = strings.TrimSpace(string(v))
	}
	return &harness.Credential{Harness: harnessName, Env: env}, nil
}

// ServeSessionBundle serves the calling session's resolved policy,
// harness-agnostic capabilities, and ConfigMap-backed skills/rules to the
// Brain container.
func (r *Runtime) ServeSessionBundle(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), 30*time.Second)
	defer cancel()
	refuse := func(status int, why string, err error) {
		r.log().Warn("session bundle refused", "reason", why, "error", err)
		http.Error(w, why, status)
	}
	later := func(err error) {
		w.Header().Set("Retry-After", attach.RetryAfter)
		refuse(http.StatusServiceUnavailable, "unavailable", err)
	}
	pod, err := r.pod(ctx, req, AudienceAttach)
	if errors.Is(err, attach.ErrUnavailable) {
		later(err)
		return
	}
	if err != nil {
		refuse(http.StatusUnauthorized, "unauthorized", err)
		return
	}
	sessionID, err := r.sessionOf(ctx, pod)
	if errors.Is(err, attach.ErrUnavailable) {
		later(err)
		return
	}
	if err != nil || sessionID == "" {
		refuse(http.StatusForbidden, "this sandbox belongs to no session", err)
		return
	}
	s, err := r.Sessions.GetSession(ctx, sessionID)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		later(err)
		return
	}
	if err != nil || s.Status == api.SessionStatusClosed || s.Status == api.SessionStatusError {
		refuse(http.StatusForbidden, "the session is over", err)
		return
	}
	sandbox, ok := r.Sandboxes(s.Profile)
	if !ok {
		refuse(http.StatusNotFound, "profile is not known", nil)
		return
	}
	bundle := harness.SessionBundle{
		Profile:      s.Profile,
		Policy:       sandbox.Policy,
		Capabilities: resolvedCapabilities(sandbox),
	}
	packs := map[string]map[string][]byte{}
	getPack := func(name string) (map[string][]byte, error) {
		if files, ok := packs[name]; ok {
			return files, nil
		}
		if r.SkillPackFiles == nil {
			return nil, fmt.Errorf("skill pack resolver is not configured")
		}
		files, err := r.SkillPackFiles(ctx, name)
		if err != nil {
			return nil, err
		}
		packs[name] = files
		return files, nil
	}
	if bundle.Policy == "" && sandbox.PolicyFrom != nil {
		files, err := getPack(sandbox.PolicyFrom.SkillPackRef)
		if err != nil {
			refuse(http.StatusInternalServerError, "could not load policyFrom skill pack", err)
			return
		}
		if data, ok := lookupPackFile(files, sandbox.PolicyFrom.Path); ok {
			bundle.Policy = string(data)
		} else {
			refuse(http.StatusNotFound, "policyFrom file not found in skill pack", nil)
			return
		}
	}
	for _, ref := range sandbox.Skills {
		files, err := getPack(ref.SkillPackRef)
		if err != nil {
			refuse(http.StatusInternalServerError, "could not load skill pack", err)
			return
		}
		clean := path.Clean(strings.Trim(ref.Path, "/"))
		isRule := strings.HasPrefix(clean, "rules/")
		if data, ok := lookupPackFile(files, clean); ok {
			if isRule {
				bundle.Rules = append(bundle.Rules, harness.BundleFile{Path: path.Base(clean), Content: data})
			} else {
				name := path.Base(clean)
				if name == "SKILL.md" {
					name = path.Base(path.Dir(clean))
				}
				bundle.Skills = append(bundle.Skills, harness.BundleFile{Path: name + "/SKILL.md", Content: data})
			}
			continue
		}
		// Match directory prefix (literal "/" or ConfigMap "--" flattened).
		flat := strings.ReplaceAll(clean, "/", "--")
		for k, data := range files {
			switch {
			case strings.HasPrefix(k, clean+"/"):
				rel := strings.TrimPrefix(k, clean+"/")
				target := path.Base(clean) + "/" + rel
				if isRule {
					bundle.Rules = append(bundle.Rules, harness.BundleFile{Path: rel, Content: data})
				} else {
					bundle.Skills = append(bundle.Skills, harness.BundleFile{Path: target, Content: data})
				}
			case strings.HasPrefix(k, flat+"--"):
				rel := strings.ReplaceAll(strings.TrimPrefix(k, flat+"--"), "--", "/")
				if isRule {
					bundle.Rules = append(bundle.Rules, harness.BundleFile{Path: rel, Content: data})
				} else {
					bundle.Skills = append(bundle.Skills, harness.BundleFile{Path: path.Base(clean) + "/" + rel, Content: data})
				}
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(bundle)
}

func lookupPackFile(files map[string][]byte, p string) ([]byte, bool) {
	clean := path.Clean(strings.Trim(p, "/"))
	if data, ok := files[clean]; ok {
		return data, true
	}
	flat := strings.ReplaceAll(clean, "/", "--")
	if data, ok := files[flat]; ok {
		return data, true
	}
	return nil, false
}

// successor reports whether a pod may have the token that went to another
// before: it is a different pod, and the one that had the token is gone.
// Without both pods' UIDs nothing tells them apart, and the answer is no.
// leaving means not yet: the pod that had it is being deleted.
func (r *Runtime) successor(ctx context.Context, pod *corev1.Pod, wasPod, wasUID any) (again, leaving bool, err error) {
	before, _ := wasUID.(string)
	if before == "" || pod.UID == "" || before == string(pod.UID) {
		return false, false, nil
	}
	name, _ := wasPod.(string)
	if name == pod.Name {
		return true, false, nil // one name, two UIDs: the earlier pod is gone
	}
	if name == "" {
		return false, false, nil
	}
	old, err := r.Client.CoreV1().Pods(r.Namespace).Get(ctx, name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return true, false, nil
	case err != nil:
		return false, false, err
	case string(old.UID) != before:
		return true, false, nil // its name is another pod's by now
	}
	return false, old.DeletionTimestamp != nil, nil
}

// Logs returns the logs of a session's sandbox pod, each line prefixed with
// its container. Without tail or follow it is the containers' logs one
// after another. tail is the last lines of the pod, whichever container
// wrote them, in the order they were written. follow streams every
// container as it writes, after the last tail lines of each.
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
	open := r.logs
	if open == nil {
		open = func(ctx context.Context, pod string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
			return r.Client.CoreV1().Pods(r.Namespace).GetLogs(pod, opts).Stream(ctx)
		}
	}
	// Every log is opened before anything is answered, so that one that
	// cannot be read is an error and not an empty log.
	last := tail != nil && !follow
	var logs []containerLog
	shut := func() {
		for _, l := range logs {
			l.stream.Close()
		}
	}
	for _, c := range pod.Spec.Containers {
		stream, err := open(ctx, podName, &corev1.PodLogOptions{Container: c.Name, TailLines: tail, Follow: follow, Timestamps: last})
		if apierrors.IsBadRequest(err) || apierrors.IsNotFound(err) {
			continue // a container that has not started has no logs; nor has a pod just gone
		}
		if err != nil {
			shut()
			return nil, fmt.Errorf("read the logs of container %s: %w", c.Name, err)
		}
		logs = append(logs, containerLog{name: c.Name, stream: stream})
	}
	pr, pw := io.Pipe()
	go func() {
		defer shut()
		switch {
		case last:
			pw.CloseWithError(lastLines(pw, logs, *tail))
		case follow:
			pw.CloseWithError(followLines(pw, logs))
		default:
			for _, l := range logs {
				if err := prefixLines(pw, l.stream, l.name+": "); err != nil {
					pw.CloseWithError(err)
					return
				}
			}
			pw.Close()
		}
	}()
	return pr, nil
}

// containerLog is one container's log, open.
type containerLog struct {
	name   string
	stream io.ReadCloser
}

// lastLines writes the last n lines of logs that carry timestamps, oldest
// first, without the timestamps.
func lastLines(dst io.Writer, logs []containerLog, n int64) error {
	type line struct {
		at   time.Time
		text string
	}
	var lines []line
	for _, l := range logs {
		var at time.Time
		br := bufio.NewReader(l.stream)
		for {
			text, err := br.ReadString('\n')
			if text != "" {
				if stamp, rest, ok := strings.Cut(text, " "); ok {
					if t, perr := time.Parse(time.RFC3339Nano, stamp); perr == nil {
						at, text = t, rest
					}
				}
				// A line without a time of its own goes with the one before.
				lines = append(lines, line{at: at, text: l.name + ": " + strings.TrimSuffix(text, "\n") + "\n"})
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
		}
	}
	sort.SliceStable(lines, func(i, j int) bool { return lines[i].at.Before(lines[j].at) })
	if int64(len(lines)) > n {
		lines = lines[int64(len(lines))-n:]
	}
	for _, l := range lines {
		if _, err := io.WriteString(dst, l.text); err != nil {
			return err
		}
	}
	return nil
}

// followLines copies every log to dst as it grows, line by line, until all
// of them end. One that fails, or a reader that left, ends them all: a log
// that goes on without one of its containers would look whole.
func followLines(dst io.Writer, logs []containerLog) error {
	var mu sync.Mutex
	var wg sync.WaitGroup
	var first error
	var once sync.Once
	// Closing a log is what ends a read that waits for its next line.
	stop := func() {
		once.Do(func() {
			for _, l := range logs {
				l.stream.Close()
			}
		})
	}
	for _, l := range logs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// A line longer than the buffer goes on as a line of its own.
			br := bufio.NewReaderSize(l.stream, 64<<10)
			var rest []byte // the start of a character cut off by the buffer's end
			for {
				text, err := br.ReadSlice('\n')
				if len(text) > 0 || len(rest) > 0 {
					line := text
					if len(rest) > 0 {
						line, rest = append(rest, text...), nil
					}
					if err == bufio.ErrBufferFull {
						// Cut between characters, not inside one.
						if cut := len(line) - incomplete(line); cut > 0 {
							line, rest = line[:cut], append([]byte(nil), line[cut:]...)
						}
					}
					mu.Lock()
					_, werr := io.WriteString(dst, l.name+": "+strings.TrimSuffix(string(line), "\n")+"\n")
					mu.Unlock()
					if werr != nil {
						stop() // the reader left
						return
					}
				}
				if err == bufio.ErrBufferFull {
					continue
				}
				if err != nil {
					if err != io.EOF {
						mu.Lock()
						if first == nil {
							first = fmt.Errorf("read the logs of container %s: %w", l.name, err)
						}
						mu.Unlock()
						stop()
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	return first
}

// incomplete returns how many bytes at the end of b begin a UTF-8 character
// that the rest of b does not finish.
func incomplete(b []byte) int {
	for n := 1; n < utf8.UTFMax && n <= len(b); n++ {
		if c := b[len(b)-n]; utf8.RuneStart(c) {
			if !utf8.FullRune(b[len(b)-n:]) {
				return n
			}
			return 0
		}
	}
	return 0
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
