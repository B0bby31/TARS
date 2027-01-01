package kube

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/b0bby31/tars/internal/attach"
	"github.com/b0bby31/tars/internal/harness"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/stream"
	"github.com/b0bby31/tars/pkg/api"
	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
)

const ns = "agent-sandboxes"

// sessions is an in-memory Sessions. One lock for all of them stands in
// for the store's lock on each.
type sessions map[string]*store.Session

var sessionsMu sync.Mutex

func (m sessions) GetSession(_ context.Context, id string) (*store.Session, error) {
	if s, ok := m[id]; ok {
		return s, nil
	}
	return nil, store.ErrNotFound
}

func (m sessions) Annotate(_ context.Context, id string, runtime map[string]any) error {
	s, ok := m[id]
	if !ok {
		return store.ErrNotFound
	}
	if s.Runtime == nil {
		s.Runtime = map[string]any{}
	}
	for k, v := range runtime {
		s.Runtime[k] = v
	}
	return nil
}

func (m sessions) AnnotateIf(ctx context.Context, id string, expect, runtime map[string]any) (bool, error) {
	sessionsMu.Lock()
	defer sessionsMu.Unlock()
	s, ok := m[id]
	if !ok {
		return false, store.ErrNotFound
	}
	if !Expected(s.Runtime, expect) {
		return false, nil
	}
	return true, m.Annotate(ctx, id, runtime)
}

// tokens maps a bearer token to the review the API server would give.
type tokens map[string]authnv1.TokenReviewStatus

// podToken is a token of a pod made by sandboxPod.
func podToken(pod, audience string) authnv1.TokenReviewStatus {
	return tokenOf(pod, "uid-"+pod, audience)
}

func tokenOf(pod, uid, audience string) authnv1.TokenReviewStatus {
	return authnv1.TokenReviewStatus{
		Authenticated: true, Audiences: []string{audience},
		User: authnv1.UserInfo{
			Username: "system:serviceaccount:" + ns + ":" + DefaultServiceAccount,
			Extra:    map[string]authnv1.ExtraValue{podNameKey: {pod}, podUIDKey: {uid}},
		},
	}
}

func newRuntime(t *testing.T, ss sessions, tk tokens, objects ...runtime.Object) *Runtime {
	t.Helper()
	client := fake.NewSimpleClientset(objects...)
	client.PrependReactor("create", "tokenreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
		review := action.(clienttesting.CreateAction).GetObject().(*authnv1.TokenReview)
		status, ok := tk[review.Spec.Token]
		if !ok {
			status = authnv1.TokenReviewStatus{Error: "unknown token"}
		}
		// Like the API server, accept only when an asked-for audience matches.
		if ok && len(review.Spec.Audiences) > 0 && (len(status.Audiences) == 0 || status.Audiences[0] != review.Spec.Audiences[0]) {
			status = authnv1.TokenReviewStatus{Error: "wrong audience"}
		}
		review.Status = status
		return true, review, nil
	})
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		claimGVR: "SandboxClaimList", poolGVR: "SandboxWarmPoolList", sandboxGVR: "SandboxList",
	})
	return &Runtime{
		Client: client, Dynamic: dyn, Namespace: ns, Sessions: ss, SecretNamespace: "agent-orchestrator",
		Sandboxes: func(profile string) (Sandbox, bool) {
			switch profile {
			case "worker":
				return Sandbox{WarmPool: "tars-worker", Hands: true}, true
			case "meta":
				return Sandbox{WarmPool: "tars-meta"}, true
			}
			return Sandbox{}, false
		},
		WorkspaceSecrets: map[string]string{"ws_app": "repo-token-app"},
	}
}

// sandboxPod is a pod as the sandbox controller makes it, with UID uid-<name>.
func sandboxPod(name, sandbox string) *corev1.Pod {
	controller := true
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID("uid-" + name), OwnerReferences: []metav1.OwnerReference{
			{APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox", Name: sandbox, Controller: &controller},
		}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "brain"}, {Name: "hands"}}},
	}
}

// bind marks a session's claim as bound to a sandbox, as the controller does.
func bind(t *testing.T, r *Runtime, sessionID, sandbox string) {
	t.Helper()
	ctx := context.Background()
	claim, err := r.claims().Get(ctx, ClaimName(sessionID), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = unstructured.SetNestedField(claim.Object, sandbox, "status", "sandbox", "name")
	if _, err := r.claims().Update(ctx, claim, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestClaimNames(t *testing.T) {
	a, b := ClaimName("Thread/One ☃ with a very long identifier that goes on and on"), ClaimName("thread-one")
	for _, name := range []string{a, b, ClaimName(""), ClaimName("../../etc")} {
		if len(name) > 63 || strings.Trim(name, "abcdefghijklmnopqrstuvwxyz0123456789-") != "" || !strings.HasPrefix(name, "tars-sess-") {
			t.Errorf("%q is not a usable object name", name)
		}
	}
	if a == b || ClaimName("x") != ClaimName("x") || ClaimName("A") == ClaimName("a") {
		t.Error("claim names must be stable and distinct per session id")
	}
}

func TestProvisionAndRelease(t *testing.T) {
	ctx := context.Background()
	expires := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	ss := sessions{"s 1": {ID: "s 1", Profile: "worker", ExpiresAt: &expires}, "s2": {ID: "s2", Profile: "nope"}}
	r := newRuntime(t, ss, nil)
	if err := r.Provision(ctx, ss["s2"]); err == nil {
		t.Fatal("a profile without a pool was provisioned")
	}
	if err := r.Provision(ctx, ss["s 1"]); err != nil {
		t.Fatal(err)
	}
	// Provisioning twice is harmless.
	if err := r.Provision(ctx, ss["s 1"]); err != nil {
		t.Fatal(err)
	}
	claim, err := r.claims().Get(ctx, ClaimName("s 1"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pool, _, _ := unstructured.NestedString(claim.Object, "spec", "warmPoolRef", "name")
	shutdown, _, _ := unstructured.NestedString(claim.Object, "spec", "lifecycle", "shutdownTime")
	// Past its time the claim is deleted, not kept: the lifecycle's default is Retain.
	if policy, _, _ := unstructured.NestedString(claim.Object, "spec", "lifecycle", "shutdownPolicy"); policy != "Delete" {
		t.Errorf("shutdownPolicy = %q", policy)
	}
	if pool != "tars-worker" || shutdown != "2030-01-01T00:10:00Z" || claim.GetAnnotations()[AnnotationSession] != "s 1" || claim.GetLabels()[LabelSession] == "" {
		t.Fatalf("claim = %v", claim.Object)
	}
	if got := ss["s 1"].Runtime; got["sandboxClaimName"] != ClaimName("s 1") || got["sandboxNamespace"] != ns {
		t.Fatalf("Session.runtime = %v", got)
	}
	for i := 0; i < 2; i++ { // releasing twice is harmless too
		if err := r.Release(ctx, "s 1"); err != nil {
			t.Fatal(err)
		}
	}
	if list, _ := r.claims().List(ctx, metav1.ListOptions{}); len(list.Items) != 0 {
		t.Fatalf("%d claims left after release", len(list.Items))
	}
}

// TestSuspendAndResume: a hibernating session's sandbox is suspended and
// its claim kept; provisioning the session again runs the same sandbox.
func TestSuspendAndResume(t *testing.T) {
	ctx := context.Background()
	ss := sessions{"s1": {ID: "s1", Profile: "worker"}}
	r := newRuntime(t, ss, nil)
	sandboxes := r.Dynamic.Resource(sandboxGVR).Namespace(ns)
	mode := func() string {
		t.Helper()
		sb, err := sandboxes.Get(ctx, "sandbox-a", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		m, _, _ := unstructured.NestedString(sb.Object, "spec", "operatingMode")
		return m
	}
	// Nothing to suspend yet: no claim, then a claim bound to nothing.
	if err := r.Suspend(ctx, "s1"); err != nil {
		t.Fatal(err)
	}
	if err := r.Provision(ctx, ss["s1"]); err != nil {
		t.Fatal(err)
	}
	if err := r.Suspend(ctx, "s1"); err != nil {
		t.Fatal(err)
	}
	if _, err := sandboxes.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "agents.x-k8s.io/v1beta1", "kind": "Sandbox",
		"metadata": map[string]any{"name": "sandbox-a", "namespace": ns},
		"spec":     map[string]any{"operatingMode": "Running"},
	}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	bind(t, r, "s1", "sandbox-a")

	for i := 0; i < 2; i++ { // suspending twice is harmless
		if err := r.Suspend(ctx, "s1"); err != nil {
			t.Fatal(err)
		}
		if got := mode(); got != "Suspended" {
			t.Fatalf("after suspending the sandbox is %q", got)
		}
	}
	if list, _ := r.claims().List(ctx, metav1.ListOptions{}); len(list.Items) != 1 {
		t.Fatalf("suspending left %d claims", len(list.Items))
	}
	// A claim of a hibernated session is not one to clean up.
	ss["s1"].Status = api.SessionStatusHibernated
	if err := r.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if list, _ := r.claims().List(ctx, metav1.ListOptions{}); len(list.Items) != 1 {
		t.Fatal("reconciling deleted the claim of a hibernated session")
	}
	if err := r.Provision(ctx, ss["s1"]); err != nil {
		t.Fatal(err)
	}
	if got := mode(); got != "Running" {
		t.Fatalf("after waking the sandbox is %q", got)
	}
	// A sandbox that is gone does not stand in the way of either.
	if err := sandboxes.Delete(ctx, "sandbox-a", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := r.Suspend(ctx, "s1"); err != nil {
		t.Fatal(err)
	}
	if err := r.Release(ctx, "s1"); err != nil {
		t.Fatal(err)
	}
}

func TestAttachIdentity(t *testing.T) {
	ctx := context.Background()
	ss := sessions{"s1": {ID: "s1", Profile: "worker", Status: api.SessionStatusStarting}}
	tk := tokens{
		"brain":    podToken("pod-a", AudienceAttach),
		"hands":    podToken("pod-a", AudienceWorkspace),
		"no-pod":   {Authenticated: true, Audiences: []string{AudienceAttach}, User: authnv1.UserInfo{Username: "system:serviceaccount:" + ns + ":tars-sandbox"}},
		"other-ns": {Authenticated: true, Audiences: []string{AudienceAttach}, User: authnv1.UserInfo{Username: "system:serviceaccount:default:tars-sandbox", Extra: map[string]authnv1.ExtraValue{podNameKey: {"pod-a"}, podUIDKey: {"uid-pod-a"}}}},
		// Another service account of the sandbox namespace, a token without
		// a UID, the token of an earlier pod of that name, and of no pod.
		"other-sa":  {Authenticated: true, Audiences: []string{AudienceAttach}, User: authnv1.UserInfo{Username: "system:serviceaccount:" + ns + ":default", Extra: map[string]authnv1.ExtraValue{podNameKey: {"pod-a"}, podUIDKey: {"uid-pod-a"}}}},
		"no-uid":    {Authenticated: true, Audiences: []string{AudienceAttach}, User: authnv1.UserInfo{Username: "system:serviceaccount:" + ns + ":tars-sandbox", Extra: map[string]authnv1.ExtraValue{podNameKey: {"pod-a"}}}},
		"stale-uid": tokenOf("pod-a", "uid-of-an-earlier-pod-a", AudienceAttach),
		"gone":      podToken("pod-gone", AudienceAttach),
	}
	r := newRuntime(t, ss, tk, sandboxPod("pod-a", "sandbox-a"), sandboxPod("pod-warm", "sandbox-warm"))
	auth := func(token string) (attach.Identity, error) {
		req := httptest.NewRequest(http.MethodGet, "/internal/acp/attach", nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		return r.Authenticate(req)
	}
	// Only the Brain's token, bound to a pod of the sandbox namespace, attaches.
	for _, bad := range []string{"", "unknown", "hands", "no-pod", "other-ns", "other-sa", "no-uid", "stale-uid", "gone"} {
		if who, err := auth(bad); err == nil {
			t.Errorf("token %q attached as %q", bad, who)
		}
	}
	who, err := auth("brain")
	if err != nil || who != "pod-a" {
		t.Fatalf("brain token: %q %v", who, err)
	}
	// A deployment may name the sandboxes' service account otherwise.
	r.ServiceAccount = "default"
	if _, err := auth("brain"); err == nil {
		t.Error("a token of tars-sandbox attached where sandboxes run as default")
	}
	if who, err := auth("other-sa"); err != nil || who != "pod-a" {
		t.Errorf("the configured service account: %q %v", who, err)
	}
	r.ServiceAccount = ""

	// The pod's sandbox is unclaimed: the relay waits.
	waiting, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
	if id, err := r.Session(waiting, who); err == nil {
		t.Fatalf("an unclaimed sandbox resolved to session %q", id)
	}
	cancel()
	// Once the session's claim is bound to that sandbox, it resolves.
	if err := r.Provision(ctx, ss["s1"]); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(200 * time.Millisecond)
		bind(t, r, "s1", "sandbox-a")
	}()
	waiting, cancel = context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if id, err := r.Session(waiting, who); err != nil || id != "s1" {
		t.Fatalf("Session = %q %v", id, err)
	}
	if ss["s1"].Runtime["sandboxPod"] != "pod-a" || ss["s1"].Runtime["sandboxName"] != "sandbox-a" {
		t.Fatalf("Session.runtime = %v", ss["s1"].Runtime)
	}
	// A pod that no longer exists stops waiting.
	if _, err := r.Session(ctx, "pod-gone"); err == nil {
		t.Fatal("a missing pod resolved")
	}
}

func TestSetup(t *testing.T) {
	ctx := context.Background()
	schemaJSON := `{"outputSchema":{"type":"object"}}`
	ss := sessions{
		"w": {ID: "w", Profile: "worker", Harness: "claude", Model: "claude-sonnet-4-6", ProfileSnapshot: json.RawMessage(schemaJSON),
			Workspace: &api.SessionWorkspace{WorkspaceID: "ws_app", Location: "https://example.com/app.git", Ref: "main", BranchName: "tars/w-1"}},
		"m": {ID: "m", Profile: "meta", Harness: "agy", ProfileSnapshot: json.RawMessage(`{}`)},
	}
	r := newRuntime(t, ss, nil)
	w, err := r.Setup(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(w.ACP.MCPServers)
	want := `[{"type":"http","name":"hands","url":"http://localhost:8000/mcp","headers":[]},` +
		`{"name":"tars-result","command":"/usr/local/bin/tars-brain-runner","args":["result-tool"],"env":[{"name":"TARS_OUTPUT_SCHEMA","value":"{\"type\":\"object\"}"},{"name":"TARS_RESULT_SOCKET","value":"/tmp/tars-result.sock"}]}]`
	if string(raw) != want || w.ACP.Cwd != "/workspace" || w.Start.Repository != "https://example.com/app.git" || w.Start.Ref != "main" || w.Start.Branch != "tars/w-1" ||
		w.Start.Harness != "claude" || w.Start.Model != "claude-sonnet-4-6" || !strings.Contains(string(w.ACP.Meta), `"claudeCode"`) {
		t.Fatalf("worker setup: %s %+v meta=%s", raw, w.Start, w.ACP.Meta)
	}
	m, err := r.Setup(ctx, "m")
	if err != nil || len(m.ACP.MCPServers) != 0 || m.Start.Repository != "" || m.Start.Harness != "agy" || len(m.ACP.Meta) != 0 {
		t.Fatalf("meta setup: %+v meta=%s %v", m, m.ACP.Meta, err)
	}
	ss["m"].Status = api.SessionStatusError
	if _, err := r.Setup(ctx, "m"); err == nil {
		t.Fatal("a session that is over was set up")
	}
	if _, err := r.Setup(ctx, "missing"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing session: %v", err)
	}
	// A profile that is not known, or no longer: no setup at all, rather
	// than one without the profile's session meta.
	r.Sandboxes = func(string) (Sandbox, bool) { return Sandbox{}, false }
	if setup, err := r.Setup(ctx, "w"); err == nil {
		t.Fatalf("a session of an unknown profile was set up: %+v", setup)
	}
}

func TestWorkspaceToken(t *testing.T) {
	ctx := context.Background()
	ss := sessions{
		"s1": {ID: "s1", Profile: "worker", Status: api.SessionStatusStarting, Workspace: &api.SessionWorkspace{WorkspaceID: "ws_app"}},
		"s2": {ID: "s2", Profile: "worker", Status: api.SessionStatusStarting},
	}
	tk := tokens{
		"hands-a": podToken("pod-a", AudienceWorkspace), "brain-a": podToken("pod-a", AudienceAttach),
		"hands-b": podToken("pod-b", AudienceWorkspace), "hands-warm": podToken("pod-warm", AudienceWorkspace),
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "repo-token-app", Namespace: "agent-orchestrator"}, Data: map[string][]byte{"token": []byte("ghp_secret\n")}}
	r := newRuntime(t, ss, tk, secret, sandboxPod("pod-a", "sb-a"), sandboxPod("pod-b", "sb-b"), sandboxPod("pod-warm", "sb-warm"))
	for id, sb := range map[string]string{"s1": "sb-a", "s2": "sb-b"} {
		if err := r.Provision(ctx, ss[id]); err != nil {
			t.Fatal(err)
		}
		bind(t, r, id, sb)
	}
	get := func(token string) (int, string) {
		req := httptest.NewRequest(http.MethodPost, WorkspaceTokenPath, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		r.WorkspaceToken(rec, req)
		body, _ := io.ReadAll(rec.Body)
		return rec.Code, strings.TrimSpace(string(body))
	}
	// The Brain's token, a warm pod and a session without a workspace get nothing.
	for token, want := range map[string]int{"brain-a": 401, "nobody": 401, "hands-warm": 403, "hands-b": 404} {
		if code, body := get(token); code != want || strings.Contains(body, "ghp_") {
			t.Errorf("%s: %d %s, want %d", token, code, body, want)
		}
	}
	if code, body := get("hands-a"); code != 200 || body != `{"token":"ghp_secret"}` {
		t.Fatalf("hands of the session: %d %s", code, body)
	}
	// Once only.
	if code, body := get("hands-a"); code != 403 || strings.Contains(body, "ghp_") {
		t.Fatalf("second request: %d %s", code, body)
	}
}

// TestWorkspaceTokensOfSeveralRepositories: each session's Hands gets the
// token of the repository that session works in, and a public repository
// none.
func TestWorkspaceTokensOfSeveralRepositories(t *testing.T) {
	ctx := context.Background()
	at := func(ws string) *api.SessionWorkspace { return &api.SessionWorkspace{WorkspaceID: ws} }
	ss := sessions{
		"s-app": {ID: "s-app", Profile: "worker", Status: api.SessionStatusStarting, Workspace: at("ws_app")},
		"s-lib": {ID: "s-lib", Profile: "worker", Status: api.SessionStatusStarting, Workspace: at("ws_lib")},
		"s-pub": {ID: "s-pub", Profile: "worker", Status: api.SessionStatusStarting, Workspace: at("ws_public")},
	}
	tk, objects := tokens{}, []runtime.Object{
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "repo-token-app", Namespace: "agent-orchestrator"}, Data: map[string][]byte{"token": []byte("token-of-app")}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "repo-token-lib", Namespace: "agent-orchestrator"}, Data: map[string][]byte{"token": []byte("token-of-lib")}},
	}
	for id := range ss {
		tk["hands-"+id] = podToken("pod-"+id, AudienceWorkspace)
		objects = append(objects, sandboxPod("pod-"+id, "sb-"+id))
	}
	r := newRuntime(t, ss, tk, objects...)
	r.WorkspaceSecrets = map[string]string{"ws_app": "repo-token-app", "ws_lib": "repo-token-lib"}
	for id := range ss {
		if err := r.Provision(ctx, ss[id]); err != nil {
			t.Fatal(err)
		}
		bind(t, r, id, "sb-"+id)
	}
	for id, want := range map[string]string{"s-app": `{"token":"token-of-app"}`, "s-lib": `{"token":"token-of-lib"}`, "s-pub": `{"token":""}`} {
		req := httptest.NewRequest(http.MethodPost, WorkspaceTokenPath, nil)
		req.Header.Set("Authorization", "Bearer hands-"+id)
		rec := httptest.NewRecorder()
		r.WorkspaceToken(rec, req)
		if got := strings.TrimSpace(rec.Body.String()); rec.Code != 200 || got != want {
			t.Errorf("%s: %d %s, want %s", id, rec.Code, got, want)
		}
	}
}

// TestWorkspaceTokenAfterResume: the pod a suspended sandbox comes back as
// gets the token once more; no pod gets it while the one that has it lives.
func TestWorkspaceTokenAfterResume(t *testing.T) {
	ctx := context.Background()
	ss := sessions{"s1": {ID: "s1", Profile: "worker", Status: api.SessionStatusStarting, Workspace: &api.SessionWorkspace{WorkspaceID: "ws_app"}}}
	tk := tokens{
		"hands-a": tokenOf("pod-a", "uid-1", AudienceWorkspace), "hands-b": podToken("pod-b", AudienceWorkspace),
		"hands-a2": tokenOf("pod-a", "uid-2", AudienceWorkspace), "hands-c": podToken("pod-c", AudienceWorkspace),
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "repo-token-app", Namespace: "agent-orchestrator"}, Data: map[string][]byte{"token": []byte("ghp_secret")}}
	first := sandboxPod("pod-a", "sb-a")
	first.UID = "uid-1"
	r := newRuntime(t, ss, tk, secret, first, sandboxPod("pod-b", "sb-a"))
	if err := r.Provision(ctx, ss["s1"]); err != nil {
		t.Fatal(err)
	}
	bind(t, r, "s1", "sb-a")
	get := func(token string) int {
		req := httptest.NewRequest(http.MethodPost, WorkspaceTokenPath, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		r.WorkspaceToken(rec, req)
		if rec.Code == http.StatusServiceUnavailable && rec.Header().Get("Retry-After") == "" {
			t.Errorf("%s: asked to wait without Retry-After", token)
		}
		return rec.Code
	}
	if code := get("hands-a"); code != 200 {
		t.Fatalf("the first pod: %d", code)
	}
	// Not twice, and not to a second pod of the sandbox beside the first.
	if a, b := get("hands-a"), get("hands-b"); a != 403 || b != 403 {
		t.Fatalf("while the first pod lives: %d %d", a, b)
	}
	// Suspended and resumed: the sandbox's pod is a new one of that name.
	pods := r.Client.CoreV1().Pods(ns)
	if err := pods.Delete(ctx, "pod-a", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if code := get("hands-a"); code != 401 {
		t.Fatalf("a pod that is gone: %d", code)
	}
	second := sandboxPod("pod-a", "sb-a")
	second.UID = "uid-2"
	if _, err := pods.Create(ctx, second, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	// The token the earlier pod of that name left behind is not the new pod's.
	if code := get("hands-a"); code != 401 {
		t.Fatalf("the token of the pod before: %d", code)
	}
	if code := get("hands-a2"); code != 200 {
		t.Fatalf("the pod the sandbox came back as: %d", code)
	}
	if code := get("hands-a2"); code != 403 {
		t.Fatalf("the same pod again: %d", code)
	}
	if got := ss["s1"].Runtime["workspaceTokenIssuedToUID"]; got != "uid-2" {
		t.Fatalf("issued to %v", got)
	}

	// Resumed as a pod of another name while the one before is still being
	// deleted: asked to wait, not refused, and served once it is gone.
	leaving := metav1.Now()
	second.DeletionTimestamp, second.Finalizers = &leaving, []string{"example.com/slow"}
	if _, err := pods.Update(ctx, second, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := pods.Create(ctx, sandboxPod("pod-c", "sb-a"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if code := get("hands-c"); code != 503 {
		t.Fatalf("while the pod before terminates: %d", code)
	}
	if err := pods.Delete(ctx, "pod-a", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if code := get("hands-c"); code != 200 {
		t.Fatalf("once the pod before is gone: %d", code)
	}
}

// reading is a Sessions whose readers all see the session before any of
// them goes on, as concurrent requests on several replicas would.
type reading struct {
	sessions
	mu      sync.Mutex
	waiting int
	all     chan struct{}
	want    int
}

func (m *reading) GetSession(ctx context.Context, id string) (*store.Session, error) {
	sessionsMu.Lock()
	s, err := m.sessions.GetSession(ctx, id)
	if err == nil {
		s = s.Clone()
	}
	sessionsMu.Unlock()
	m.mu.Lock()
	if m.waiting++; m.waiting == m.want {
		close(m.all)
	}
	m.mu.Unlock()
	<-m.all
	return s, err
}

// TestWorkspaceTokenIsIssuedOnce: requests that all find the token not yet
// issued do not all get it.
func TestWorkspaceTokenIsIssuedOnce(t *testing.T) {
	ctx := context.Background()
	const requests = 8
	ss := sessions{"s1": {ID: "s1", Profile: "worker", Status: api.SessionStatusStarting, Workspace: &api.SessionWorkspace{WorkspaceID: "ws_app"}}}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "repo-token-app", Namespace: "agent-orchestrator"}, Data: map[string][]byte{"token": []byte("ghp_secret")}}
	r := newRuntime(t, ss, tokens{"hands-a": podToken("pod-a", AudienceWorkspace)}, secret, sandboxPod("pod-a", "sb-a"))
	if err := r.Provision(ctx, ss["s1"]); err != nil {
		t.Fatal(err)
	}
	bind(t, r, "s1", "sb-a")
	r.Sessions = &reading{sessions: ss, all: make(chan struct{}), want: requests}
	codes := make(chan int, requests)
	for i := 0; i < requests; i++ {
		go func() {
			req := httptest.NewRequest(http.MethodPost, WorkspaceTokenPath, nil)
			req.Header.Set("Authorization", "Bearer hands-a")
			rec := httptest.NewRecorder()
			r.WorkspaceToken(rec, req)
			if rec.Code != 200 && strings.Contains(rec.Body.String(), "ghp_") {
				t.Error("a refusal carries the token")
			}
			codes <- rec.Code
		}()
	}
	got := map[int]int{}
	for i := 0; i < requests; i++ {
		got[<-codes]++
	}
	if got[200] != 1 || got[403] != requests-1 {
		t.Fatalf("answers by status: %v", got)
	}
}

// TestSandboxOwner: a pod is its sandbox's only when the Sandbox controls it.
func TestSandboxOwner(t *testing.T) {
	yes, no := true, false
	for name, c := range map[string]struct {
		owners []metav1.OwnerReference
		want   string
	}{
		"controlled by a sandbox":    {[]metav1.OwnerReference{{APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox", Name: "sb", Controller: &yes}}, "sb"},
		"a later version":            {[]metav1.OwnerReference{{APIVersion: "agents.x-k8s.io/v1", Kind: "Sandbox", Name: "sb", Controller: &yes}}, "sb"},
		"owned, not controlled":      {[]metav1.OwnerReference{{APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox", Name: "sb", Controller: &no}}, ""},
		"no controller flag":         {[]metav1.OwnerReference{{APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox", Name: "sb"}}, ""},
		"a Sandbox of another group": {[]metav1.OwnerReference{{APIVersion: "example.com/v1", Kind: "Sandbox", Name: "sb", Controller: &yes}}, ""},
		"no group":                   {[]metav1.OwnerReference{{Kind: "Sandbox", Name: "sb", Controller: &yes}}, ""},
		"another kind":               {[]metav1.OwnerReference{{APIVersion: "agents.x-k8s.io/v1beta1", Kind: "SandboxClaim", Name: "sb", Controller: &yes}}, ""},
		"a second reference": {[]metav1.OwnerReference{
			{APIVersion: "example.com/v1", Kind: "Sandbox", Name: "forged"},
			{APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox", Name: "sb", Controller: &yes},
		}, "sb"},
		"none": {nil, ""},
	} {
		got, err := owningSandbox(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", OwnerReferences: c.owners}})
		if got != c.want || (err == nil) != (c.want != "") {
			t.Errorf("%s: %q %v, want %q", name, got, err, c.want)
		}
	}
	// A pod with a forged reference attaches to no session and gets no token.
	ctx := context.Background()
	ss := sessions{"s1": {ID: "s1", Profile: "worker", Status: api.SessionStatusStarting, Workspace: &api.SessionWorkspace{WorkspaceID: "ws_app"}}}
	forged := sandboxPod("pod-x", "sb-a")
	forged.OwnerReferences = []metav1.OwnerReference{{Kind: "Sandbox", Name: "sb-a"}}
	r := newRuntime(t, ss, tokens{"hands-x": podToken("pod-x", AudienceWorkspace)}, forged)
	if err := r.Provision(ctx, ss["s1"]); err != nil {
		t.Fatal(err)
	}
	bind(t, r, "s1", "sb-a")
	req := httptest.NewRequest(http.MethodPost, WorkspaceTokenPath, nil)
	req.Header.Set("Authorization", "Bearer hands-x")
	rec := httptest.NewRecorder()
	r.WorkspaceToken(rec, req)
	if rec.Code != 403 {
		t.Errorf("a pod no sandbox controls: %d %s", rec.Code, rec.Body)
	}
	waiting, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
	defer cancel()
	if id, err := r.Session(waiting, "pod-x"); err == nil {
		t.Errorf("it resolved to session %q", id)
	}
}

// TestLogs: the last lines are the pod's, not each container's; following
// streams every container; a log that cannot be read is an error.
func TestLogs(t *testing.T) {
	ctx := context.Background()
	ss := sessions{
		"s1":   {ID: "s1", Runtime: map[string]any{"sandboxPod": "pod-a"}},
		"none": {ID: "none"},
		"gone": {ID: "gone", Runtime: map[string]any{"sandboxPod": "pod-gone"}},
	}
	r := newRuntime(t, ss, nil, sandboxPod("pod-a", "sb-a"))
	logs := map[string]string{
		"brain": "2026-01-01T00:00:01.5Z b1\n2026-01-01T00:00:03Z b2\n2026-01-01T00:00:05.000000001Z b3\n",
		"hands": "2026-01-01T00:00:02Z h1\n2026-01-01T00:00:04Z h2\n2026-01-01T00:00:05Z h3 has spaces\n",
	}
	var mu sync.Mutex
	var asked []corev1.PodLogOptions
	fail := map[string]error{}
	r.logs = func(_ context.Context, pod string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, *opts)
		if err := fail[opts.Container]; err != nil {
			return nil, err
		}
		text := logs[opts.Container]
		if !opts.Timestamps {
			var plain []string
			for _, line := range strings.SplitAfter(text, "\n") {
				_, rest, _ := strings.Cut(line, " ")
				plain = append(plain, rest)
			}
			text = strings.Join(plain, "")
		}
		return io.NopCloser(strings.NewReader(text)), nil
	}
	read := func(session string, tail *int64, follow bool) string {
		t.Helper()
		rc, err := r.Logs(ctx, session, tail, follow)
		if err != nil {
			t.Fatal(err)
		}
		defer rc.Close()
		raw, err := io.ReadAll(rc)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	if got := read("s1", nil, false); got != "brain: b1\nbrain: b2\nbrain: b3\nhands: h1\nhands: h2\nhands: h3 has spaces\n" {
		t.Errorf("all of it: %q", got)
	}
	three := int64(3)
	if got := read("s1", &three, false); got != "hands: h2\nhands: h3 has spaces\nbrain: b3\n" {
		t.Errorf("the last three lines: %q", got)
	}
	// Each container is asked for no more than that many.
	if last := asked[len(asked)-1]; last.TailLines == nil || *last.TailLines != 3 || !last.Timestamps || last.Follow {
		t.Errorf("asked for %+v", last)
	}
	zero, many := int64(0), int64(100)
	if got := read("s1", &zero, false); got != "" {
		t.Errorf("no lines: %q", got)
	}
	if got := read("s1", &many, false); strings.Count(got, "\n") != 6 || !strings.HasPrefix(got, "brain: b1\nhands: h1\n") {
		t.Errorf("more than there are: %q", got)
	}
	// Following: both containers, every line whole and under its own name.
	got := strings.Split(strings.TrimSuffix(read("s1", nil, true), "\n"), "\n")
	sort.Strings(got)
	if strings.Join(got, "|") != "brain: b1|brain: b2|brain: b3|hands: h1|hands: h2|hands: h3 has spaces" {
		t.Errorf("following: %q", got)
	}
	for _, o := range asked[len(asked)-2:] {
		if !o.Follow || o.Timestamps {
			t.Errorf("following asked for %+v", o)
		}
	}

	// A container that has not started is left out; anything else fails.
	fail["hands"] = apierrors.NewBadRequest(`container "hands" in pod "pod-a" is waiting to start: ContainerCreating`)
	if got := read("s1", nil, false); got != "brain: b1\nbrain: b2\nbrain: b3\n" {
		t.Errorf("without the container that waits: %q", got)
	}
	fail["hands"] = apierrors.NewForbidden(schema.GroupResource{Resource: "pods/log"}, "pod-a", errors.New("not allowed"))
	for _, follow := range []bool{false, true} {
		if rc, err := r.Logs(ctx, "s1", nil, follow); err == nil || !apierrors.IsForbidden(errors.Unwrap(err)) {
			if rc != nil {
				rc.Close()
			}
			t.Errorf("follow=%v: a log that may not be read: %v", follow, err)
		}
	}
	// No sandbox, or one whose pod is gone: no logs, and no error.
	if got := read("none", nil, false) + read("gone", &three, true); got != "" {
		t.Errorf("without a pod: %q", got)
	}
}

func TestReconcile(t *testing.T) {
	ctx := context.Background()
	ss := sessions{
		"live":   {ID: "live", Profile: "worker", Status: api.SessionStatusIdle},
		"closed": {ID: "closed", Profile: "worker", Status: api.SessionStatusClosed},
		"gone":   {ID: "gone", Profile: "worker", Status: api.SessionStatusIdle},
		"new":    {ID: "new", Profile: "worker", Status: api.SessionStatusStarting},
	}
	r := newRuntime(t, ss, nil)
	for _, s := range ss {
		if err := r.Provision(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	delete(ss, "gone")
	// Claims are old enough to judge, except the new one.
	list, _ := r.claims().List(ctx, metav1.ListOptions{})
	for i := range list.Items {
		c := &list.Items[i]
		age := time.Hour
		if c.GetAnnotations()[AnnotationSession] == "new" {
			age = time.Second
			delete(ss, "new") // its session has not committed yet
		}
		c.SetCreationTimestamp(metav1.NewTime(time.Now().Add(-age)))
		if _, err := r.claims().Update(ctx, c, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	// A claim that is not a session's is left alone.
	foreign := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": claimGVR.GroupVersion().String(), "kind": "SandboxClaim",
		"metadata": map[string]any{"name": "someone-elses", "namespace": ns},
	}}
	if _, err := r.claims().Create(ctx, foreign, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := r.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	left := map[string]bool{}
	list, _ = r.claims().List(ctx, metav1.ListOptions{})
	for _, c := range list.Items {
		left[c.GetName()] = true
	}
	if len(left) != 3 || !left[ClaimName("live")] || !left[ClaimName("new")] || !left["someone-elses"] {
		t.Fatalf("claims left: %v", left)
	}
}

func TestPrefixLines(t *testing.T) {
	var out strings.Builder
	if err := prefixLines(&out, io.MultiReader(strings.NewReader("one\ntw"), strings.NewReader("o\nthree")), "brain: "); err != nil {
		t.Fatal(err)
	}
	if out.String() != "brain: one\nbrain: two\nbrain: three" {
		t.Fatalf("%q", out.String())
	}
}

// TestIdentityThatCannotBeChecked: an API server that cannot be asked is not
// a credential that was refused. The relay and Hands are told to come back,
// and do, where a refusal would end them.
func TestIdentityThatCannotBeChecked(t *testing.T) {
	ctx := context.Background()
	ss := sessions{"s1": {ID: "s1", Profile: "worker", Status: api.SessionStatusStarting, Workspace: &api.SessionWorkspace{WorkspaceID: "ws_app"}}}
	tk := tokens{
		"brain": podToken("pod-a", AudienceAttach), "hands": podToken("pod-a", AudienceWorkspace),
		"gone": podToken("pod-gone", AudienceAttach),
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "repo-token-app", Namespace: "agent-orchestrator"}, Data: map[string][]byte{"token": []byte("ghp_secret")}}
	r := newRuntime(t, ss, tk, secret, sandboxPod("pod-a", "sb-a"))
	if err := r.Provision(ctx, ss["s1"]); err != nil {
		t.Fatal(err)
	}
	bind(t, r, "s1", "sb-a")
	var mu sync.Mutex
	down := map[string]bool{}
	outage := func(what string, on bool) {
		mu.Lock()
		defer mu.Unlock()
		down[what] = on
	}
	failing := func(what string) clienttesting.ReactionFunc {
		return func(clienttesting.Action) (bool, runtime.Object, error) {
			mu.Lock()
			defer mu.Unlock()
			if down[what] {
				return true, nil, apierrors.NewServiceUnavailable("the API server is restarting")
			}
			return false, nil, nil
		}
	}
	client := r.Client.(*fake.Clientset)
	client.PrependReactor("get", "pods", failing("pods"))
	client.PrependReactor("create", "tokenreviews", failing("reviews"))
	r.Dynamic.(*dynamicfake.FakeDynamicClient).PrependReactor("list", "sandboxclaims", failing("claims"))

	auth := func(token string) error {
		req := httptest.NewRequest(http.MethodGet, "/internal/acp/attach", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		_, err := r.Authenticate(req)
		return err
	}
	hands := func() (int, string, string) {
		req := httptest.NewRequest(http.MethodPost, WorkspaceTokenPath, nil)
		req.Header.Set("Authorization", "Bearer hands")
		rec := httptest.NewRecorder()
		r.WorkspaceToken(rec, req)
		return rec.Code, rec.Header().Get("Retry-After"), rec.Body.String()
	}
	for _, what := range []string{"pods", "reviews"} {
		outage(what, true)
		if err := auth("brain"); !errors.Is(err, attach.ErrUnavailable) {
			t.Errorf("%s out of reach: Authenticate = %v, want one that can be tried again", what, err)
		}
		if code, after, body := hands(); code != http.StatusServiceUnavailable || after == "" || strings.Contains(body, "ghp_") {
			t.Errorf("%s out of reach: the workspace token answered %d (Retry-After %q) %s", what, code, after, body)
		}
		outage(what, false)
	}
	// The claims tell which session a pod belongs to.
	outage("claims", true)
	if code, after, _ := hands(); code != http.StatusServiceUnavailable || after == "" {
		t.Errorf("claims out of reach: the workspace token answered %d (Retry-After %q)", code, after)
	}
	outage("claims", false)
	// What the API server did answer stays a refusal.
	for _, bad := range []string{"unknown", "hands", "gone"} {
		if err := auth(bad); err == nil || errors.Is(err, attach.ErrUnavailable) {
			t.Errorf("token %q: %v, want a refusal", bad, err)
		}
	}
	// And nothing was spent meanwhile: the same pod is served when it asks again.
	if err := auth("brain"); err != nil {
		t.Errorf("after the outage: %v", err)
	}
	if code, _, body := hands(); code != http.StatusOK || !strings.Contains(body, "ghp_secret") {
		t.Errorf("after the outage: %d %s", code, body)
	}
}

// failingLog is a log that breaks off after what it holds.
type failingLog struct {
	io.Reader
	err error
}

func (f *failingLog) Read(p []byte) (int, error) {
	n, err := f.Reader.Read(p)
	if err == io.EOF {
		err = f.err
	}
	return n, err
}

func (f *failingLog) Close() error { return nil }

// TestFollowEndsWhenOneLogFails: a container whose log breaks off ends the
// whole follow with its error, though another container's log stays open
// and quiet. The client would otherwise go on with half of the logs.
func TestFollowEndsWhenOneLogFails(t *testing.T) {
	ss := sessions{"s1": {ID: "s1", Runtime: map[string]any{"sandboxPod": "pod-a"}}}
	r := newRuntime(t, ss, nil, sandboxPod("pod-a", "sb-a"))
	idle, held := io.Pipe() // never written to, closed only by Logs
	defer held.Close()
	r.logs = func(_ context.Context, _ string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
		if opts.Container == "brain" {
			return &failingLog{Reader: strings.NewReader("b1\n"), err: io.ErrUnexpectedEOF}, nil
		}
		return idle, nil
	}
	rc, err := r.Logs(context.Background(), "s1", nil, true)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	type result struct {
		text string
		err  error
	}
	read := make(chan result, 1)
	go func() {
		raw, err := io.ReadAll(rc)
		read <- result{string(raw), err}
	}()
	select {
	case got := <-read:
		if got.text != "brain: b1\n" || !errors.Is(got.err, io.ErrUnexpectedEOF) {
			t.Errorf("follow ended with %q, %v", got.text, got.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("follow went on after one container's log had failed")
	}
	// The log that was still open has been closed.
	if _, err := held.Write([]byte("x")); err == nil {
		t.Error("the idle log is still open")
	}

	// As SSE, the stream ends, so that the client can tell and follow again.
	idle2, held2 := io.Pipe()
	defer held2.Close()
	idle = idle2
	rc, err = r.Logs(context.Background(), "s1", nil, true)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	served := make(chan string, 1)
	go func() {
		rec := httptest.NewRecorder()
		stream.ServeLines(context.Background(), rec, rc, stream.Options{})
		served <- rec.Body.String()
	}()
	select {
	case body := <-served:
		if !strings.Contains(body, `data: "brain: b1"`) {
			t.Errorf("served %q", body)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the SSE stream went on after one container's log had failed")
	}
}

// TestFollowKeepsCharactersWhole: a line longer than the buffer goes on as a
// line of its own, and is cut between characters. A character cut in two has
// a line end and the container's name between its halves, and is lost.
func TestFollowKeepsCharactersWhole(t *testing.T) {
	ss := sessions{"s1": {ID: "s1", Runtime: map[string]any{"sandboxPod": "pod-a"}}}
	r := newRuntime(t, ss, nil, sandboxPod("pod-a", "sb-a"))
	// The buffer ends after the first byte of the euro sign, of the 4-byte
	// character after the next bufferful, and so on.
	long := strings.Repeat("a", 64<<10-1) + "\u20ac" + strings.Repeat("b", 64<<10-3) + "\U0001F600" + "c\n"
	r.logs = func(_ context.Context, _ string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
		if opts.Container == "brain" {
			// An unfinished character at the very end is passed on as it is.
			return io.NopCloser(strings.NewReader(long + "end\xe2")), nil
		}
		return io.NopCloser(strings.NewReader("")), nil
	}
	rc, err := r.Logs(context.Background(), "s1", nil, true)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatal(err)
	}
	var text strings.Builder
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	for i, line := range lines {
		rest, ok := strings.CutPrefix(line, "brain: ")
		if !ok {
			t.Fatalf("line %d is not the container's: %.40q", i, line)
		}
		if i < len(lines)-1 && !utf8.ValidString(rest) {
			t.Errorf("line %d is not UTF-8: it ends in %q", i, rest[max(0, len(rest)-8):])
		}
		text.WriteString(rest)
	}
	if want := strings.ReplaceAll(long, "\n", "") + "end\xe2"; text.String() != want {
		t.Errorf("the pieces do not add up to the line: %d bytes of %d in %d lines", text.Len(), len(want), len(lines))
	}

	// And so it reaches a client of the SSE stream.
	rc, err = r.Logs(context.Background(), "s1", nil, true)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		defer rc.Close()
		stream.ServeLines(req.Context(), w, rc, stream.Options{})
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var sent strings.Builder
	in := bufio.NewReaderSize(res.Body, 1<<20)
	for !strings.Contains(sent.String(), "\U0001F600c") {
		line, err := in.ReadString('\n')
		if err != nil {
			t.Fatalf("the stream ended early (%v) after %d bytes", err, sent.Len())
		}
		data, ok := strings.CutPrefix(strings.TrimSuffix(line, "\n"), "data: ")
		if !ok {
			continue
		}
		var piece string
		if err := json.Unmarshal([]byte(data), &piece); err != nil {
			t.Fatal(err)
		}
		if strings.ContainsRune(piece, utf8.RuneError) {
			t.Fatalf("a character was lost: an event ends in %q", piece[max(0, len(piece)-12):])
		}
		sent.WriteString(piece)
	}
	if !strings.Contains(sent.String(), "brain: \u20acb") {
		t.Error("the euro sign did not arrive whole")
	}
}

func TestHarnessCredential(t *testing.T) {
	ctx := context.Background()
	ss := sessions{
		"s1": {ID: "s1", Profile: "worker", Harness: "claude", Status: api.SessionStatusStarting},
	}
	tk := tokens{
		"brain-a":    tokenOf("pod-a", "uid-1", AudienceAttach),
		"hands-a":    tokenOf("pod-a", "uid-1", AudienceWorkspace),
		"brain-warm": podToken("pod-warm", AudienceAttach),
		"brain-a2":   tokenOf("pod-a", "uid-2", AudienceAttach),
		"brain-b":    podToken("pod-b", AudienceAttach),
	}
	claudeSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: HarnessSecretPrefix + "claude", Namespace: "agent-orchestrator"},
		Data:       map[string][]byte{"ANTHROPIC_API_KEY": []byte("sk-ant-only\n")},
	}
	agySecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: HarnessSecretPrefix + "agy", Namespace: "agent-orchestrator"},
		Data:       map[string][]byte{"GEMINI_API_KEY": []byte("gem-never-leaked\n")},
	}
	first := sandboxPod("pod-a", "sb-a")
	first.UID = "uid-1"
	r := newRuntime(t, ss, tk, claudeSecret, agySecret, first, sandboxPod("pod-warm", "sb-warm"))
	if err := r.Provision(ctx, ss["s1"]); err != nil {
		t.Fatal(err)
	}
	bind(t, r, "s1", "sb-a")

	get := func(tok string) (int, string, string) {
		req := httptest.NewRequest(http.MethodPost, HarnessCredentialPath, nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		r.ServeHarnessCredential(rec, req)
		return rec.Code, strings.TrimSpace(rec.Body.String()), rec.Header().Get("Cache-Control")
	}

	// Wrong audience, missing token, and warm pod are refused without secrets.
	for tok, want := range map[string]int{"hands-a": 401, "nobody": 401, "brain-warm": 403} {
		if code, body, _ := get(tok); code != want || strings.Contains(body, "sk-ant") || strings.Contains(body, "gem-") {
			t.Errorf("%s: %d %s, want %d", tok, code, body, want)
		}
	}
	code, body, cc := get("brain-a")
	if code != 200 || cc != "no-store" || !strings.Contains(body, "sk-ant-only") || strings.Contains(body, "gem-never-leaked") {
		t.Fatalf("brain-a: %d cc=%q %s", code, cc, body)
	}
	// Second request from the same pod UID is refused.
	if code, body, _ := get("brain-a"); code != 403 || strings.Contains(body, "sk-ant") {
		t.Fatalf("second request: %d %s", code, body)
	}

	// Resume as a new pod UID while the old pod terminates -> 503; once gone -> 200 once.
	pods := r.Client.CoreV1().Pods(ns)
	leaving := metav1.Now()
	first.DeletionTimestamp, first.Finalizers = &leaving, []string{"example.com/slow"}
	if _, err := pods.Update(ctx, first, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := pods.Create(ctx, sandboxPod("pod-b", "sb-a"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if code, _, _ := get("brain-b"); code != 503 {
		t.Fatalf("while old pod terminates: %d", code)
	}
	if err := pods.Delete(ctx, "pod-a", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if code, _, _ := get("brain-b"); code != 200 {
		t.Fatalf("successor pod after old pod gone: %d", code)
	}
	if code, _, _ := get("brain-b"); code != 403 {
		t.Fatalf("successor pod second request: %d", code)
	}
}

func TestHarnessCredentialIssuedOnceConcurrently(t *testing.T) {
	ctx := context.Background()
	const requests = 8
	ss := sessions{"s1": {ID: "s1", Profile: "worker", Harness: "claude", Status: api.SessionStatusStarting}}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: HarnessSecretPrefix + "claude", Namespace: "agent-orchestrator"},
		Data:       map[string][]byte{"ANTHROPIC_API_KEY": []byte("sk-race")},
	}
	r := newRuntime(t, ss, tokens{"brain-a": podToken("pod-a", AudienceAttach)}, secret, sandboxPod("pod-a", "sb-a"))
	if err := r.Provision(ctx, ss["s1"]); err != nil {
		t.Fatal(err)
	}
	bind(t, r, "s1", "sb-a")
	r.Sessions = &reading{sessions: ss, all: make(chan struct{}), want: requests}
	codes := make(chan int, requests)
	for range requests {
		go func() {
			req := httptest.NewRequest(http.MethodPost, HarnessCredentialPath, nil)
			req.Header.Set("Authorization", "Bearer brain-a")
			rec := httptest.NewRecorder()
			r.ServeHarnessCredential(rec, req)
			codes <- rec.Code
		}()
	}
	okCount := 0
	for range requests {
		if <-codes == http.StatusOK {
			okCount++
		}
	}
	if okCount != 1 {
		t.Fatalf("expected strictly 1 OK response, got %d", okCount)
	}
}

func TestSessionBundle(t *testing.T) {
	ctx := context.Background()
	ss := sessions{"s1": {ID: "s1", Profile: "worker", Harness: "agy", Status: api.SessionStatusStarting}}
	tk := tokens{
		"brain-a":    podToken("pod-a", AudienceAttach),
		"hands-a":    podToken("pod-a", AudienceWorkspace),
		"brain-warm": podToken("pod-warm", AudienceAttach),
	}
	r := newRuntime(t, ss, tk, sandboxPod("pod-a", "sb-a"), sandboxPod("pod-warm", "sb-warm"))
	tr := true
	r.Sandboxes = func(profile string) (Sandbox, bool) {
		if profile != "worker" {
			return Sandbox{}, false
		}
		return Sandbox{
			WarmPool:     "tars-worker",
			Hands:        true,
			PolicyFrom:   &v1alpha1.PolicyFromRef{SkillPackRef: "local-policies", Path: "policies/worker.md"},
			Skills:       []v1alpha1.SkillRef{{SkillPackRef: "core", Path: "skills/sec"}, {SkillPackRef: "core", Path: "rules/ro.md"}},
			Capabilities: v1alpha1.ProfileCapabilities{WorkspaceRead: &tr},
		}, true
	}
	r.SkillPackFiles = func(_ context.Context, pack string) (map[string][]byte, error) {
		switch pack {
		case "local-policies":
			return map[string][]byte{"policies--worker.md": []byte("# Worker Policy")}, nil
		case "core":
			return map[string][]byte{
				"skills/sec/SKILL.md": []byte("# Sec"),
				"rules/ro.md":         []byte("# RO"),
			}, nil
		}
		return nil, store.ErrNotFound
	}
	if err := r.Provision(ctx, ss["s1"]); err != nil {
		t.Fatal(err)
	}
	bind(t, r, "s1", "sb-a")

	get := func(tok string) (int, []byte) {
		req := httptest.NewRequest(http.MethodPost, SessionBundlePath, nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		r.ServeSessionBundle(rec, req)
		return rec.Code, rec.Body.Bytes()
	}
	if code, _ := get("hands-a"); code != 401 {
		t.Fatalf("hands token: %d", code)
	}
	if code, _ := get("brain-warm"); code != 403 {
		t.Fatalf("warm pod: %d", code)
	}
	code, raw := get("brain-a")
	if code != 200 {
		t.Fatalf("brain-a: %d %s", code, raw)
	}
	var got harness.SessionBundle
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.Policy != "# Worker Policy" || !got.Capabilities.WorkspaceRead || len(got.Skills) != 1 || len(got.Rules) != 1 {
		t.Fatalf("unexpected bundle: %+v", got)
	}
}
