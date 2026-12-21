package kube

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/b0bby31/tars/internal/attach"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/api"
)

const ns = "agent-sandboxes"

// sessions is an in-memory Sessions.
type sessions map[string]*store.Session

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

// tokens maps a bearer token to the review the API server would give.
type tokens map[string]authnv1.TokenReviewStatus

func podToken(pod, audience string) authnv1.TokenReviewStatus {
	return authnv1.TokenReviewStatus{
		Authenticated: true, Audiences: []string{audience},
		User: authnv1.UserInfo{
			Username: "system:serviceaccount:" + ns + ":tars-sandbox",
			Extra:    map[string]authnv1.ExtraValue{podNameKey: {pod}},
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

func sandboxPod(name, sandbox string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, OwnerReferences: []metav1.OwnerReference{{Kind: "Sandbox", Name: sandbox}}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "brain"}, {Name: "hands"}}},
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
		"no-pod":   {Authenticated: true, Audiences: []string{AudienceAttach}, User: authnv1.UserInfo{Username: "system:serviceaccount:" + ns + ":x"}},
		"other-ns": {Authenticated: true, Audiences: []string{AudienceAttach}, User: authnv1.UserInfo{Username: "system:serviceaccount:default:x", Extra: map[string]authnv1.ExtraValue{podNameKey: {"pod-a"}}}},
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
	for _, bad := range []string{"", "unknown", "hands", "no-pod", "other-ns"} {
		if who, err := auth(bad); err == nil {
			t.Errorf("token %q attached as %q", bad, who)
		}
	}
	who, err := auth("brain")
	if err != nil || who != "pod-a" {
		t.Fatalf("brain token: %q %v", who, err)
	}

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
		"w": {ID: "w", Profile: "worker", ProfileSnapshot: json.RawMessage(schemaJSON),
			Workspace: &api.SessionWorkspace{WorkspaceID: "ws_app", Location: "https://example.com/app.git", Ref: "main", BranchName: "tars/w-1"}},
		"m": {ID: "m", Profile: "meta", ProfileSnapshot: json.RawMessage(`{}`)},
	}
	r := newRuntime(t, ss, nil)
	w, err := r.Setup(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(w.ACP.MCPServers)
	want := `[{"type":"http","name":"hands","url":"http://localhost:8000/mcp","headers":[]},` +
		`{"name":"tars-result","command":"/usr/local/bin/tars-brain-runner","args":["result-tool"],"env":[{"name":"TARS_OUTPUT_SCHEMA","value":"{\"type\":\"object\"}"},{"name":"TARS_RESULT_SOCKET","value":"/tmp/tars-result.sock"}]}]`
	if string(raw) != want || w.ACP.Cwd != "/workspace" || w.Start.Repository != "https://example.com/app.git" || w.Start.Ref != "main" || w.Start.Branch != "tars/w-1" {
		t.Fatalf("worker setup: %s %+v", raw, w.Start)
	}
	m, err := r.Setup(ctx, "m")
	if err != nil || len(m.ACP.MCPServers) != 0 || m.Start.Repository != "" {
		t.Fatalf("meta setup: %+v %v", m, err)
	}
	ss["m"].Status = api.SessionStatusError
	if _, err := r.Setup(ctx, "m"); err == nil {
		t.Fatal("a session that is over was set up")
	}
	if _, err := r.Setup(ctx, "missing"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing session: %v", err)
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
	tk := tokens{"hands-a": podToken("pod-a", AudienceWorkspace), "hands-b": podToken("pod-b", AudienceWorkspace)}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "repo-token-app", Namespace: "agent-orchestrator"}, Data: map[string][]byte{"token": []byte("ghp_secret")}}
	first, other := sandboxPod("pod-a", "sb-a"), sandboxPod("pod-b", "sb-a")
	first.UID, other.UID = "uid-1", "uid-other"
	r := newRuntime(t, ss, tk, secret, first, other)
	if err := r.Provision(ctx, ss["s1"]); err != nil {
		t.Fatal(err)
	}
	bind(t, r, "s1", "sb-a")
	get := func(token string) int {
		req := httptest.NewRequest(http.MethodPost, WorkspaceTokenPath, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		r.WorkspaceToken(rec, req)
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
	if code := get("hands-a"); code != 403 {
		t.Fatalf("a pod that is gone: %d", code)
	}
	second := sandboxPod("pod-a", "sb-a")
	second.UID = "uid-2"
	if _, err := pods.Create(ctx, second, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if code := get("hands-a"); code != 200 {
		t.Fatalf("the pod the sandbox came back as: %d", code)
	}
	if code := get("hands-a"); code != 403 {
		t.Fatalf("the same pod again: %d", code)
	}
	if got := ss["s1"].Runtime["workspaceTokenIssuedToUID"]; got != "uid-2" {
		t.Fatalf("issued to %v", got)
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
