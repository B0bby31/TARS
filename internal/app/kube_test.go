package app_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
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

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/internal/relay"
	"github.com/b0bby31/tars/internal/runtime/kube"
	"github.com/b0bby31/tars/internal/stream"
	"github.com/b0bby31/tars/pkg/api"
)

// TestKubernetesSession runs a session on the Kubernetes runtime against
// fake API clients, with a real relay and harness process standing in for
// the sandbox pod: the relay attaches while its sandbox is still warm, the
// session's claim is bound to it afterwards, the workspace is prepared
// before the harness starts, and closing the session deletes the claim.
func TestKubernetesSession(t *testing.T) {
	const sandboxes, own = "agent-sandboxes", "agent-orchestrator"
	claims := schema.GroupVersionResource{Group: "extensions.agents.x-k8s.io", Version: "v1beta1", Resource: "sandboxclaims"}
	pools := schema.GroupVersionResource{Group: "extensions.agents.x-k8s.io", Version: "v1beta1", Resource: "sandboxwarmpools"}
	profilesGVR := schema.GroupVersionResource{Group: "tars.io", Version: "v1alpha1", Resource: "agentprofiles"}
	object := func(apiVersion, kind, namespace, name string, spec map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": apiVersion, "kind": kind, "metadata": map[string]any{"name": name, "namespace": namespace}, "spec": spec,
		}}
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{claims: "SandboxClaimList", pools: "SandboxWarmPoolList", profilesGVR: "AgentProfileList"},
		object("tars.io/v1alpha1", "AgentProfile", own, "default", map[string]any{
			"role":    "coding-agent",
			"hands":   map[string]any{"provider": "agent-sandbox"},
			"sandbox": map[string]any{"warmPool": "tars-default"},
		}),
		object("extensions.agents.x-k8s.io/v1beta1", "SandboxWarmPool", sandboxes, "tars-default", map[string]any{}),
	)
	client := fake.NewSimpleClientset(
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pod-1", Namespace: sandboxes, UID: "uid-1", OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox", Name: "sb-1", Controller: new(true)},
			}},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "brain"}, {Name: "hands"}}},
		},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "repo-app", Namespace: own}, Data: map[string][]byte{"token": []byte("repo-token")}},
	)
	client.PrependReactor("create", "tokenreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
		review := action.(clienttesting.CreateAction).GetObject().(*authnv1.TokenReview)
		audience := map[string]string{"brain-token": kube.AudienceAttach, "hands-token": kube.AudienceWorkspace}[review.Spec.Token]
		if audience != "" && audience == review.Spec.Audiences[0] {
			review.Status = authnv1.TokenReviewStatus{
				Authenticated: true, Audiences: []string{audience},
				User: authnv1.UserInfo{
					Username: "system:serviceaccount:" + sandboxes + ":tars-sandbox",
					Extra: map[string]authnv1.ExtraValue{
						"authentication.kubernetes.io/pod-name": {"pod-1"}, "authentication.kubernetes.io/pod-uid": {"uid-1"},
					},
				},
			}
		}
		return true, review, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	profiles := kube.NewProfiles(dyn, own, sandboxes, 0)
	if err := profiles.Start(ctx, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	k := &kube.Runtime{
		Client: client, Dynamic: dyn, Namespace: sandboxes, Sandboxes: profiles.Sandbox,
		WorkspaceSecrets: map[string]string{"ws_app": "repo-app"}, SecretNamespace: own,
	}
	a := app.New(app.Config{
		Token: token, Engine: fast(), Stream: stream.Options{Keepalive: 100 * time.Millisecond},
		Profiles: profiles, Kube: k,
		Workspaces: &engine.Workspaces{Default: "ws_app", Items: []api.Workspace{
			{WorkspaceID: "ws_app", Name: "acme/app", Kind: api.WorkspaceKindGitRemote, Location: "https://example.com/acme/app.git", DefaultRef: "main"},
		}},
	})
	internal := httptest.NewServer(a.Internal)
	a.Start()
	srv := httptest.NewServer(a.Handler)
	r := &replica{srv: srv}

	// Hands, as the relay sees it: it records what it is asked to prepare.
	var mu sync.Mutex
	var prepared []relay.Start
	hands := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var start relay.Start
		_ = json.NewDecoder(req.Body).Decode(&start)
		mu.Lock()
		prepared = append(prepared, start)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))

	// The sandbox pod's Brain: it attaches before any session exists.
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	pod := exec.Command(self, roleRelay, self, roleHarness)
	pod.Env = append(os.Environ(),
		"TARS_ATTACH_URL=ws://"+internal.Listener.Addr().String()+relay.AttachPath,
		"TARS_ATTACH_TOKEN=brain-token", "TARS_HANDS_PREPARE_URL="+hands.URL+"/prepare")
	pod.Stderr = os.Stderr
	if err := pod.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pod.Process.Kill()
		_ = pod.Wait()
		srv.CloseClientConnections()
		srv.Close()
		a.Close()
		internal.CloseClientConnections()
		internal.Close()
		hands.Close()
	})
	time.Sleep(300 * time.Millisecond) // let it attach and wait, warm

	// The sandbox controller: it binds the session's claim to the warm sandbox.
	go func() {
		for ctx.Err() == nil {
			list, err := dyn.Resource(claims).Namespace(sandboxes).List(ctx, metav1.ListOptions{})
			if err == nil {
				for i := range list.Items {
					c := &list.Items[i]
					if bound, _, _ := unstructured.NestedString(c.Object, "status", "sandbox", "name"); bound == "" {
						_ = unstructured.SetNestedField(c.Object, "sb-1", "status", "sandbox", "name")
						_, _ = dyn.Resource(claims).Namespace(sandboxes).Update(ctx, c, metav1.UpdateOptions{})
					}
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()

	res := r.call(t, http.MethodPost, "/v1/sessions", prompt("k8s.One_1", "r1", "m1", fakeharness.Step{Say: "from the sandbox"}), "Accept", "text/event-stream")
	fs, _ := frames(t, res, nil)
	res.Body.Close()
	if last := fs[len(fs)-1]; last.typ != "RUN_FINISHED" || textOf(fs) != "from the sandbox" {
		t.Fatalf("the run ended with %s %v, text %q", last.typ, last.data, textOf(fs))
	}

	session := r.get(t, "/v1/sessions/k8s.One_1")
	rt, _ := session["runtime"].(map[string]any)
	if rt["sandboxNamespace"] != sandboxes || rt["sandboxClaimName"] != kube.ClaimName("k8s.One_1") || rt["sandboxPod"] != "pod-1" {
		t.Fatalf("Session.runtime = %v", rt)
	}
	ws, _ := session["workspace"].(map[string]any)
	mu.Lock()
	if len(prepared) != 1 || prepared[0].Repository != "https://example.com/acme/app.git" || prepared[0].Ref != "main" || prepared[0].Branch != ws["branchName"] || prepared[0].Branch == "" {
		t.Fatalf("Hands was asked to prepare %+v; the session's workspace is %v", prepared, ws)
	}
	mu.Unlock()

	// Hands, with its own token, gets the repository token once; the
	// Brain's token gets nothing.
	token := func(bearer string) (int, string) {
		req, _ := http.NewRequest(http.MethodPost, internal.URL+kube.WorkspaceTokenPath, nil)
		req.Header.Set("Authorization", "Bearer "+bearer)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		return res.StatusCode, strings.TrimSpace(string(body))
	}
	if code, body := token("brain-token"); code != http.StatusUnauthorized || strings.Contains(body, "repo-token") {
		t.Fatalf("the Brain's token: %d %s", code, body)
	}
	if code, body := token("hands-token"); code != http.StatusOK || body != `{"token":"repo-token"}` {
		t.Fatalf("Hands' token: %d %s", code, body)
	}
	if code, body := token("hands-token"); code != http.StatusForbidden || strings.Contains(body, "repo-token") {
		t.Fatalf("a second request: %d %s", code, body)
	}

	// Logs come from the pod, each line named after its container.
	res = r.call(t, http.MethodGet, "/v1/sessions/k8s.One_1/logs", nil)
	logs, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if string(logs) != "brain: fake logshands: fake logs" {
		t.Fatalf("logs = %q", logs)
	}

	// A second turn uses the same sandbox; closing releases it.
	history, _ := r.get(t, "/v1/sessions/k8s.One_1/messages")["messages"].([]any)
	history = append(history, map[string]any{"id": "m2", "role": "user", "content": fakeharness.Script{Steps: []fakeharness.Step{{Say: "again"}}}.Prompt("")})
	res = r.call(t, http.MethodPost, "/v1/sessions", map[string]any{
		"threadId": "k8s.One_1", "runId": "r2", "protocolVersion": "1.0", "messages": history,
	}, "Accept", "text/event-stream")
	fs, _ = frames(t, res, nil)
	res.Body.Close()
	if last := fs[len(fs)-1]; last.typ != "RUN_FINISHED" || textOf(fs) != "again" {
		t.Fatalf("the second run ended with %s %v, text %q", last.typ, last.data, textOf(fs))
	}
	res = r.call(t, http.MethodPost, "/v1/sessions/k8s.One_1/close", nil)
	res.Body.Close()
	eventually(t, "the claim to be deleted", func() bool {
		list, err := dyn.Resource(claims).Namespace(sandboxes).List(ctx, metav1.ListOptions{})
		return err == nil && len(list.Items) == 0
	})
}

// TestKubernetesRuntimeHarnessSelection runs relay.Main(nil) (no fixed harness
// command) against fake Kubernetes clients and verifies that the warm pod
// fetches only the chosen harness's credential once, fetches the session
// bundle, stages $HOME + hibernation symlink, and completes a turn.
func TestKubernetesRuntimeHarnessSelection(t *testing.T) {
	const sandboxes, own = "agent-sandboxes", "agent-orchestrator"
	claims := schema.GroupVersionResource{Group: "extensions.agents.x-k8s.io", Version: "v1beta1", Resource: "sandboxclaims"}
	pools := schema.GroupVersionResource{Group: "extensions.agents.x-k8s.io", Version: "v1beta1", Resource: "sandboxwarmpools"}
	profilesGVR := schema.GroupVersionResource{Group: "tars.io", Version: "v1alpha1", Resource: "agentprofiles"}
	object := func(apiVersion, kind, namespace, name string, spec map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": apiVersion, "kind": kind, "metadata": map[string]any{"name": name, "namespace": namespace}, "spec": spec,
		}}
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{claims: "SandboxClaimList", pools: "SandboxWarmPoolList", profilesGVR: "AgentProfileList"},
		object("tars.io/v1alpha1", "AgentProfile", own, "default", map[string]any{
			"role":         "coding-agent",
			"policy":       "Use hands.",
			"capabilities": map[string]any{"workspaceRead": true},
			"hands":        map[string]any{"provider": "agent-sandbox"},
			"sandbox":      map[string]any{"warmPool": "tars-default"},
		}),
		object("extensions.agents.x-k8s.io/v1beta1", "SandboxWarmPool", sandboxes, "tars-default", map[string]any{}),
	)
	client := fake.NewSimpleClientset(
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pod-dyn", Namespace: sandboxes, UID: "uid-dyn", OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox", Name: "sb-dyn", Controller: new(true)},
			}},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "brain"}, {Name: "hands"}}},
		},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: kube.HarnessSecretPrefix + "claude", Namespace: own}, Data: map[string][]byte{"ANTHROPIC_API_KEY": []byte("sk-dyn")}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: kube.HarnessSecretPrefix + "agy", Namespace: own}, Data: map[string][]byte{"GEMINI_API_KEY": []byte("gem-never")}},
	)
	client.PrependReactor("create", "tokenreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
		review := action.(clienttesting.CreateAction).GetObject().(*authnv1.TokenReview)
		if review.Spec.Token == "brain-dyn" && len(review.Spec.Audiences) > 0 && review.Spec.Audiences[0] == kube.AudienceAttach {
			review.Status = authnv1.TokenReviewStatus{
				Authenticated: true, Audiences: []string{kube.AudienceAttach},
				User: authnv1.UserInfo{
					Username: "system:serviceaccount:" + sandboxes + ":tars-sandbox",
					Extra: map[string]authnv1.ExtraValue{
						"authentication.kubernetes.io/pod-name": {"pod-dyn"}, "authentication.kubernetes.io/pod-uid": {"uid-dyn"},
					},
				},
			}
		}
		return true, review, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	profiles := kube.NewProfiles(dyn, own, sandboxes, 0)
	if err := profiles.Start(ctx, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	k := &kube.Runtime{Client: client, Dynamic: dyn, Namespace: sandboxes, Sandboxes: profiles.Sandbox, SecretNamespace: own}
	a := app.New(app.Config{
		Token: token, Engine: fast(), Stream: stream.Options{Keepalive: 100 * time.Millisecond},
		Profiles: profiles, Kube: k,
	})
	internal := httptest.NewServer(a.Internal)
	a.Start()
	srv := httptest.NewServer(a.Handler)
	r := &replica{srv: srv}

	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	home := tmp + "/home"
	state := tmp + "/state"
	if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatal(err)
	}
	wrapper := tmp + "/fake-claude"
	envDump := tmp + "/env.txt"
	wrapperScript := "#!/bin/sh\nenv > " + envDump + "\nexec " + self + " " + roleHarness + "\n"
	if err := os.WriteFile(wrapper, []byte(wrapperScript), 0o755); err != nil {
		t.Fatal(err)
	}
	pod := exec.Command(self, roleRelay)
	pod.Env = append(os.Environ(),
		"HOME="+home,
		"TARS_STATE_DIR="+state,
		"BRAIN_CLAUDE_BIN="+wrapper,
		"TARS_ATTACH_URL=ws://"+internal.Listener.Addr().String()+relay.AttachPath,
		"TARS_ATTACH_TOKEN=brain-dyn",
		"TARS_HARNESS_CREDENTIAL_URL="+internal.URL+kube.HarnessCredentialPath,
		"TARS_SESSION_BUNDLE_URL="+internal.URL+kube.SessionBundlePath,
	)
	pod.Stderr = os.Stderr
	if err := pod.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pod.Process.Kill()
		_ = pod.Wait()
		srv.CloseClientConnections()
		srv.Close()
		a.Close()
		internal.CloseClientConnections()
		internal.Close()
	})
	time.Sleep(250 * time.Millisecond)

	go func() {
		for ctx.Err() == nil {
			list, err := dyn.Resource(claims).Namespace(sandboxes).List(ctx, metav1.ListOptions{})
			if err == nil {
				for i := range list.Items {
					c := &list.Items[i]
					if bound, _, _ := unstructured.NestedString(c.Object, "status", "sandbox", "name"); bound == "" {
						_ = unstructured.SetNestedField(c.Object, "sb-dyn", "status", "sandbox", "name")
						_, _ = dyn.Resource(claims).Namespace(sandboxes).Update(ctx, c, metav1.UpdateOptions{})
					}
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()

	body := map[string]any{
		"threadId": "k8s-dyn-1", "runId": "r1", "protocolVersion": "1.0",
		"messages":       []any{map[string]any{"id": "m1", "role": "user", "content": fakeharness.Script{Steps: []fakeharness.Step{{Say: "dynamic claude"}}}.Prompt("")}},
		"forwardedProps": map[string]any{"session": map[string]any{"harness": "claude", "model": "claude-sonnet-4-6"}},
	}
	res := r.call(t, http.MethodPost, "/v1/sessions", body, "Accept", "text/event-stream")
	fs, _ := frames(t, res, nil)
	res.Body.Close()
	if last := fs[len(fs)-1]; last.typ != "RUN_FINISHED" || textOf(fs) != "dynamic claude" {
		t.Fatalf("run ended with %s %v, text %q", last.typ, last.data, textOf(fs))
	}

	// Verify hibernation symlink, sanitized env, and one-time credential fetch.
	if target, err := os.Readlink(home + "/.claude/projects"); err != nil || target != state+"/claude-projects" {
		t.Fatalf("projects symlink = %q, %v", target, err)
	}
	dumped, err := os.ReadFile(envDump)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(dumped), "ANTHROPIC_API_KEY=sk-dyn") || strings.Contains(string(dumped), "gem-never") || strings.Contains(string(dumped), "TARS_ATTACH_TOKEN=") {
		t.Fatalf("unexpected harness env: %s", dumped)
	}
	req, _ := http.NewRequest(http.MethodPost, internal.URL+kube.HarnessCredentialPath, nil)
	req.Header.Set("Authorization", "Bearer brain-dyn")
	res2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res2.Body.Close()
	if res2.StatusCode != http.StatusForbidden {
		t.Fatalf("second credential fetch returned %d, want 403", res2.StatusCode)
	}
}
