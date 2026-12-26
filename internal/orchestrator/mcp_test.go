package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	store "github.com/b0bby31/tars/internal/taskstore"
	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
)

type bearerRoundTripper struct {
	token string
	base  http.RoundTripper
}

func (rt *bearerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	if rt.token != "" {
		clone.Header.Set("Authorization", "Bearer "+rt.token)
	}
	base := rt.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(clone)
}

func connectMCPClient(t *testing.T, ctx context.Context, mcpURL, token string) *mcp.ClientSession {
	t.Helper()
	client := mcp.NewClient(&mcp.Implementation{Name: "tars-test-client", Version: "v1.0.0"}, nil)
	httpClient := &http.Client{Transport: &bearerRoundTripper{token: token}}
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint:   mcpURL,
		HTTPClient: httpClient,
	}, nil)
	if err != nil {
		t.Fatalf("connect MCP client: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func toolText(t *testing.T, res *mcp.CallToolResult) string {
	t.Helper()
	if res == nil || len(res.Content) == 0 {
		t.Fatalf("empty MCP tool result: %+v", res)
	}
	tc, ok := res.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("expected TextContent, got %T", res.Content[0])
	}
	return tc.Text
}

func metaOrchestratorProfile(name string, maxChildren int, allowed ...string) *v1alpha1.AgentProfile {
	return &v1alpha1.AgentProfile{
		TypeMeta: v1alpha1.TypeMeta{APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindAgentProfile},
		Metadata: v1alpha1.ObjectMeta{Name: name, Namespace: "agent-orchestrator"},
		Spec: v1alpha1.AgentProfileSpec{
			Description: "Meta-orchestrator",
			Brain: v1alpha1.BrainSpec{
				Harness: "agy",
				Image:   "ghcr.io/b0bby31/tars/agy-brain:latest",
			},
			Policy: "# Meta policy\n",
			Hands: v1alpha1.HandsSpec{
				Provider:     "none",
				AllowedTools: []string{"mcp(tars/*)"},
			},
			Orchestration: &v1alpha1.OrchestrationSpec{
				AllowSpawn:           true,
				MaxChildren:          maxChildren,
				AllowedChildProfiles: allowed,
			},
			PromptTemplate: "{{prompt}}",
		},
	}
}

func workerProfile(name string) *v1alpha1.AgentProfile {
	p := securityReviewer()
	p.Metadata.Name = name
	p.Spec.Hands.ReadOnly = false
	p.Spec.Hands.Warmpool = "agy-cluster-dev-pool"
	p.Spec.Hands.AllowedTools = []string{"mcp(sandbox/*)"}
	p.Spec.OutputSchema = nil
	return p
}

func TestMCPAuthAndStatelessParentTokens(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	memStore := store.NewMemoryStore()
	src := &StaticProfileSource{
		Profiles: map[string]*v1alpha1.AgentProfile{
			"orchestrator":      metaOrchestratorProfile("orchestrator", 2, "security-reviewer", "k8s-gitops"),
			"other-meta":        metaOrchestratorProfile("other-meta", 2, "k8s-gitops"),
			"security-reviewer": securityReviewer(),
			"k8s-gitops":        workerProfile("k8s-gitops"),
			"tdd-implementer":   workerProfile("tdd-implementer"),
		},
	}

	var idSeq atomic.Int64
	engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(), &mockHandsProvider{},
		WithProfileSource(src),
		WithTaskIDGenerator(func() (string, error) {
			n := idSeq.Add(1)
			return "task000" + string(rune('0'+n)), nil
		}),
	)

	srv := httptest.NewServer(NewServer(cfg, engine, memStore, engine.Metrics(), WithProfileLister(engine)))
	defer srv.Close()

	ctx := context.Background()
	parentTask, err := engine.SubmitTask(ctx, SubmitTaskRequest{Prompt: "orchestrate", Profile: "orchestrator"})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = memStore.MarkClaimingHands(ctx, parentTask.TaskID, "", "", time.Now().UTC())
	_, _ = memStore.MarkRunning(ctx, parentTask.TaskID, "", "agy-brain-"+parentTask.TaskID, time.Now().UTC())

	parentToken, err := engine.MintParentToken(parentTask.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(parentToken, parentTokenPrefix) {
		t.Fatalf("unexpected parent token format: %q", parentToken)
	}

	// Unauthenticated and forged tokens receive 401 on /mcp.
	for name, tok := range map[string]string{
		"no token":      "",
		"wrong token":   "not-valid",
		"forged parent": parentToken + "deadbeef",
	} {
		resp, err := http.DefaultClient.Do(newAuthedRequest(http.MethodPost, srv.URL+"/mcp", strings.NewReader(`{}`), tok))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s on /mcp = %d, want 401", name, resp.StatusCode)
		}
	}

	// Scoped parent token MUST be rejected by /v1/* HTTP routes.
	for _, route := range []string{"/v1/profiles", "/v1/tasks/" + parentTask.TaskID} {
		resp, err := http.DefaultClient.Do(newAuthedRequest(http.MethodGet, srv.URL+route, nil, parentToken))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("parent token on %s = %d, want 401", route, resp.StatusCode)
		}
	}

	// Token verification works across a fresh Engine sharing the same store (restart safety).
	restartedEngine := NewEngine(cfg, memStore, fake.NewSimpleClientset(), &mockHandsProvider{}, WithProfileSource(src))
	caller, err := restartedEngine.VerifyParentToken(ctx, parentToken)
	if err != nil {
		t.Fatalf("VerifyParentToken on restarted engine failed: %v", err)
	}
	if caller.IsAdmin || caller.ParentTaskID != parentTask.TaskID {
		t.Fatalf("caller = %+v", caller)
	}

	// Revoked immediately once parent transitions to terminal status.
	_, _ = memStore.MarkTerminal(ctx, parentTask.TaskID, store.StatusSucceeded, time.Now().UTC(), "", nil, nil)
	if _, err := restartedEngine.VerifyParentToken(ctx, parentToken); !errors.Is(err, ErrParentNotActive) {
		t.Fatalf("expected ErrParentNotActive after completion, got %v", err)
	}
	resp, err := http.DefaultClient.Do(newAuthedRequest(http.MethodPost, srv.URL+"/mcp", strings.NewReader(`{}`), parentToken))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked parent token on /mcp = %d, want 401", resp.StatusCode)
	}
}

func TestMCPToolsGuardrailsAndIsolation(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	memStore := store.NewMemoryStore()
	kube := fake.NewSimpleClientset()

	src := &StaticProfileSource{
		Profiles: map[string]*v1alpha1.AgentProfile{
			"orchestrator":      metaOrchestratorProfile("orchestrator", 2, "security-reviewer", "k8s-gitops"),
			"other-meta":        metaOrchestratorProfile("other-meta", 2, "k8s-gitops"),
			"security-reviewer": securityReviewer(),
			"k8s-gitops":        workerProfile("k8s-gitops"),
			"tdd-implementer":   workerProfile("tdd-implementer"),
		},
	}

	var idSeq atomic.Int64
	engine := NewEngine(cfg, memStore, kube, &mockHandsProvider{},
		WithProfileSource(src),
		WithTaskIDGenerator(func() (string, error) {
			n := idSeq.Add(1)
			return "t000000" + string(rune('0'+n)), nil
		}),
	)

	srv := httptest.NewServer(NewServer(cfg, engine, memStore, engine.Metrics(), WithProfileLister(engine)))
	defer srv.Close()

	ctx := context.Background()

	// Create two active Meta-Orchestrator parents (A and B).
	parentA, err := engine.SubmitTask(ctx, SubmitTaskRequest{Prompt: "goal A", Profile: "orchestrator"})
	if err != nil {
		t.Fatal(err)
	}
	parentB, err := engine.SubmitTask(ctx, SubmitTaskRequest{Prompt: "goal B", Profile: "other-meta"})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []*store.Task{parentA, parentB} {
		_, _ = memStore.MarkClaimingHands(ctx, p.TaskID, "", "", time.Now().UTC())
		_, _ = memStore.MarkRunning(ctx, p.TaskID, "", "agy-brain-"+p.TaskID, time.Now().UTC())
	}

	tokenA, err := engine.MintParentToken(parentA.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	tokenB, err := engine.MintParentToken(parentB.TaskID)
	if err != nil {
		t.Fatal(err)
	}

	parentSession := connectMCPClient(t, ctx, srv.URL+"/mcp", tokenA)
	otherParentSession := connectMCPClient(t, ctx, srv.URL+"/mcp", tokenB)
	adminSession := connectMCPClient(t, ctx, srv.URL+"/mcp", cfg.APIToken)

	// 1. list_profiles: parent A only sees allowed non-spawner runnable profiles; admin sees all.
	resList, err := parentSession.CallTool(ctx, &mcp.CallToolParams{Name: "list_profiles", Arguments: map[string]any{}})
	if err != nil || resList.IsError {
		t.Fatalf("parent list_profiles failed: err=%v res=%+v", err, resList)
	}
	var listed struct {
		Profiles []ProfileInfo `json:"profiles"`
	}
	if err := json.Unmarshal([]byte(toolText(t, resList)), &listed); err != nil {
		t.Fatal(err)
	}
	if len(listed.Profiles) != 2 {
		t.Fatalf("parent A saw %d profiles (%+v), want 2", len(listed.Profiles), listed.Profiles)
	}
	for _, p := range listed.Profiles {
		if p.Name != "k8s-gitops" && p.Name != "security-reviewer" {
			t.Fatalf("parent A saw unallowed profile %q", p.Name)
		}
	}

	adminList, err := adminSession.CallTool(ctx, &mcp.CallToolParams{Name: "list_profiles", Arguments: map[string]any{}})
	if err != nil || adminList.IsError {
		t.Fatalf("admin list_profiles failed: err=%v res=%+v", err, adminList)
	}
	var adminListed struct {
		Profiles []ProfileInfo `json:"profiles"`
	}
	if err := json.Unmarshal([]byte(toolText(t, adminList)), &adminListed); err != nil {
		t.Fatal(err)
	}
	if len(adminListed.Profiles) < 5 {
		t.Fatalf("admin saw only %d profiles", len(adminListed.Profiles))
	}

	// 2. spawn_task enforces allowedChildProfiles and depth <= 1.
	badChildRes, err := parentSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "spawn_task",
		Arguments: map[string]any{"profile": "tdd-implementer", "prompt": "disallowed"},
	})
	if err != nil || !badChildRes.IsError {
		t.Fatalf("expected error spawning disallowed profile, err=%v res=%+v", err, badChildRes)
	}
	nestedRes, err := parentSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "spawn_task",
		Arguments: map[string]any{"profile": "other-meta", "prompt": "nested"},
	})
	if err != nil || !nestedRes.IsError {
		t.Fatalf("expected error spawning allowSpawn child, err=%v res=%+v", err, nestedRes)
	}

	// 3. spawn_task succeeds up to maxChildren=2 and rejects the 3rd.
	spawnedIDs := make([]string, 0, 2)
	for _, prof := range []string{"k8s-gitops", "security-reviewer"} {
		spRes, err := parentSession.CallTool(ctx, &mcp.CallToolParams{
			Name:      "spawn_task",
			Arguments: map[string]any{"profile": prof, "prompt": "work on " + prof},
		})
		if err != nil || spRes.IsError {
			t.Fatalf("spawn %s failed: err=%v res=%+v", prof, err, spRes)
		}
		var child store.Task
		if err := json.Unmarshal([]byte(toolText(t, spRes)), &child); err != nil {
			t.Fatal(err)
		}
		if child.ParentTaskID == nil || *child.ParentTaskID != parentA.TaskID || child.Depth != 1 {
			t.Fatalf("invalid child lineage: %+v", child)
		}
		spawnedIDs = append(spawnedIDs, child.TaskID)
	}

	thirdRes, err := parentSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "spawn_task",
		Arguments: map[string]any{"profile": "k8s-gitops", "prompt": "exceeds maxChildren"},
	})
	if err != nil || !thirdRes.IsError || !strings.Contains(toolText(t, thirdRes), "maxChildren") {
		t.Fatalf("expected maxChildren error on 3rd child, err=%v res=%+v", err, thirdRes)
	}

	// 4. Cross-parent isolation, self-inspection prevention, and no task-ID existence oracle.
	for _, forbiddenID := range []string{parentA.TaskID, parentB.TaskID, "nonexistent-task-id"} {
		getForbidden, err := parentSession.CallTool(ctx, &mcp.CallToolParams{
			Name:      "get_task",
			Arguments: map[string]any{"task_id": forbiddenID},
		})
		if err != nil || !getForbidden.IsError {
			t.Fatalf("parent A should not access %s: err=%v res=%+v", forbiddenID, err, getForbidden)
		}
		if txt := toolText(t, getForbidden); !strings.Contains(txt, ErrTaskForbidden.Error()) {
			t.Fatalf("parent A got %q for %s, want %q (uniform forbidden response)", txt, forbiddenID, ErrTaskForbidden.Error())
		}
	}
	crossGet, err := otherParentSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "get_task",
		Arguments: map[string]any{"task_id": spawnedIDs[0]},
	})
	if err != nil || !crossGet.IsError {
		t.Fatalf("parent B must not access parent A's child: err=%v res=%+v", err, crossGet)
	}
	crossCancel, err := otherParentSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "cancel_task",
		Arguments: map[string]any{"task_id": spawnedIDs[0]},
	})
	if err != nil || !crossCancel.IsError {
		t.Fatalf("parent B must not cancel parent A's child: err=%v res=%+v", err, crossCancel)
	}

	// 5. get_task_logs caps response size at maxMCPLogBytes (64KiB).
	hugeLog := strings.Repeat("A", maxMCPLogBytes+4096) + "TAIL_MARKER\n"
	_, _ = memStore.MarkTerminal(ctx, spawnedIDs[0], store.StatusSucceeded, time.Now().UTC(), "", json.RawMessage(`{"ok":true}`), &hugeLog)

	logsRes, err := parentSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "get_task_logs",
		Arguments: map[string]any{"task_id": spawnedIDs[0]},
	})
	if err != nil || logsRes.IsError {
		t.Fatalf("get_task_logs failed: err=%v res=%+v", err, logsRes)
	}
	gotLogs := toolText(t, logsRes)
	if !strings.HasPrefix(gotLogs, "[logs truncated to last 64KiB]\n") || !strings.HasSuffix(gotLogs, "TAIL_MARKER\n") {
		t.Fatalf("truncated logs unexpected prefix/suffix (len=%d)", len(gotLogs))
	}

	// 6. wait_for_tasks: times out cleanly when child 2 is still Queued, then succeeds once terminal.
	waitTimeoutRes, err := parentSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "wait_for_tasks",
		Arguments: map[string]any{"task_ids": spawnedIDs, "timeout_seconds": 1},
	})
	if err != nil || waitTimeoutRes.IsError {
		t.Fatalf("wait_for_tasks timeout failed: err=%v res=%+v", err, waitTimeoutRes)
	}
	var timedOutBody WaitForTasksResult
	if err := json.Unmarshal([]byte(toolText(t, waitTimeoutRes)), &timedOutBody); err != nil {
		t.Fatal(err)
	}
	if timedOutBody.Completed || !timedOutBody.TimedOut || len(timedOutBody.Tasks) != 2 {
		t.Fatalf("expected timed_out=true, completed=false; got %+v", timedOutBody)
	}

	// Cancel child 2 via MCP tool, then wait_for_tasks completes immediately.
	cancelRes, err := parentSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "cancel_task",
		Arguments: map[string]any{"task_id": spawnedIDs[1]},
	})
	if err != nil || cancelRes.IsError {
		t.Fatalf("cancel_task via MCP failed: err=%v res=%+v", err, cancelRes)
	}

	waitDoneRes, err := parentSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "wait_for_tasks",
		Arguments: map[string]any{"task_ids": spawnedIDs, "timeout_seconds": 5},
	})
	if err != nil || waitDoneRes.IsError {
		t.Fatalf("wait_for_tasks completed failed: err=%v res=%+v", err, waitDoneRes)
	}
	var doneBody WaitForTasksResult
	if err := json.Unmarshal([]byte(toolText(t, waitDoneRes)), &doneBody); err != nil {
		t.Fatal(err)
	}
	if !doneBody.Completed || doneBody.TimedOut || len(doneBody.Tasks) != 2 {
		t.Fatalf("expected completed=true; got %+v", doneBody)
	}

	// Ensure unused pod/meta helpers compile cleanly.
	_ = &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "unused"}}
}

func TestSpawnChildPreRunFailuresExcludedFromMaxChildren(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	memStore := store.NewMemoryStore()
	src := &StaticProfileSource{
		Profiles: map[string]*v1alpha1.AgentProfile{
			"orchestrator": metaOrchestratorProfile("orchestrator", 1, "k8s-gitops"),
			"k8s-gitops":   workerProfile("k8s-gitops"),
		},
	}

	var idSeq atomic.Int64
	engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(), &mockHandsProvider{},
		WithProfileSource(src),
		WithTaskIDGenerator(func() (string, error) {
			return "mc00000" + string(rune('0'+idSeq.Add(1))), nil
		}),
	)

	ctx := context.Background()
	parent, err := engine.SubmitTask(ctx, SubmitTaskRequest{Prompt: "root", Profile: "orchestrator"})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	_, _ = memStore.MarkClaimingHands(ctx, parent.TaskID, "", "", now)
	_, _ = memStore.MarkRunning(ctx, parent.TaskID, "", "agy-brain-"+parent.TaskID, now)

	// Child that failed before RunningAt was set must NOT count against maxChildren=1.
	preRunFail, err := engine.SpawnChildTask(ctx, parent.TaskID, SubmitTaskRequest{Profile: "k8s-gitops", Prompt: "retryable failure"})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = memStore.MarkClaimingHands(ctx, preRunFail.TaskID, "agy-hands-"+preRunFail.TaskID, cfg.SandboxNamespace, now)
	_, _ = memStore.MarkTerminal(ctx, preRunFail.TaskID, store.StatusFailed, now, "hands claim failed", nil, nil)

	// Spawning a replacement child succeeds because preRunFail had RunningAt == nil.
	ranChild, err := engine.SpawnChildTask(ctx, parent.TaskID, SubmitTaskRequest{Profile: "k8s-gitops", Prompt: "ran then failed"})
	if err != nil {
		t.Fatalf("expected replacement spawn to succeed when prior child failed before running, got: %v", err)
	}
	_, _ = memStore.MarkClaimingHands(ctx, ranChild.TaskID, "agy-hands-"+ranChild.TaskID, cfg.SandboxNamespace, now)
	_, _ = memStore.MarkRunning(ctx, ranChild.TaskID, "sb-1", "agy-brain-"+ranChild.TaskID, now)
	_, _ = memStore.MarkTerminal(ctx, ranChild.TaskID, store.StatusFailed, now, "brain pod failed", nil, nil)

	// A child that reached Running and then Failed STILL consumes maxChildren=1.
	if _, err := engine.SpawnChildTask(ctx, parent.TaskID, SubmitTaskRequest{Profile: "k8s-gitops", Prompt: "exceeds"}); !errors.Is(err, ErrMaxChildrenExceeded) {
		t.Fatalf("expected ErrMaxChildrenExceeded after post-start failure, got %v", err)
	}

	// Second parent with maxChildren=1 (maxTotalAttempts=2): repeated pre-run failures are bounded by 2*maxChildren.
	parent2, err := engine.SubmitTask(ctx, SubmitTaskRequest{Prompt: "root 2", Profile: "orchestrator"})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = memStore.MarkClaimingHands(ctx, parent2.TaskID, "", "", now)
	_, _ = memStore.MarkRunning(ctx, parent2.TaskID, "", "agy-brain-"+parent2.TaskID, now)

	for i := 0; i < 2; i++ {
		c, err := engine.SpawnChildTask(ctx, parent2.TaskID, SubmitTaskRequest{Profile: "k8s-gitops", Prompt: "broken warmpool"})
		if err != nil {
			t.Fatalf("attempt %d failed unexpectedly: %v", i+1, err)
		}
		_, _ = memStore.MarkClaimingHands(ctx, c.TaskID, "agy-hands-"+c.TaskID, cfg.SandboxNamespace, now)
		_, _ = memStore.MarkTerminal(ctx, c.TaskID, store.StatusFailed, now, "hands claim failed", nil, nil)
	}
	if _, err := engine.SpawnChildTask(ctx, parent2.TaskID, SubmitTaskRequest{Profile: "k8s-gitops", Prompt: "runaway"}); !errors.Is(err, ErrMaxChildrenExceeded) {
		t.Fatalf("expected ErrMaxChildrenExceeded on 3rd pre-run attempt (2*maxChildren), got %v", err)
	}
}

type stubParentVerifier struct {
	err error
}

func (s stubParentVerifier) VerifyParentToken(context.Context, string) (*MCPCaller, error) {
	return nil, s.err
}

func TestMCPAuthTransientErrorsReturn503(t *testing.T) {
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	transientErrs := []struct {
		name string
		err  error
	}{
		{name: "db error", err: errors.New("connection refused")},
		{name: "context deadline", err: context.DeadlineExceeded},
		{name: "wrapped db timeout", err: fmt.Errorf("load parent task p1: %w", context.DeadlineExceeded)},
	}
	for _, tc := range transientErrs {
		t.Run("transient/"+tc.name, func(t *testing.T) {
			handler := MCPAuthMiddleware("admin-token", stubParentVerifier{err: tc.err}, okHandler)
			rec := httptest.NewRecorder()
			req := newAuthedRequest(http.MethodPost, "/mcp", strings.NewReader(`{}`), "tars_pt1.p1.deadbeef")
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503", rec.Code)
			}
			if got := rec.Header().Get("WWW-Authenticate"); got != "" {
				t.Fatalf("unexpected WWW-Authenticate header on 503: %q", got)
			}
		})
	}

	rejectionErrs := []struct {
		name string
		err  error
	}{
		{name: "invalid token", err: ErrInvalidParentToken},
		{name: "parent terminal", err: ErrParentNotActive},
		{name: "max depth", err: ErrMaxDepthExceeded},
		{name: "spawn disallowed", err: ErrParentSpawnNotAllowed},
		{name: "wrapped store not found", err: fmt.Errorf("load parent task p1: %w", store.ErrNotFound)},
	}
	for _, tc := range rejectionErrs {
		t.Run("rejection/"+tc.name, func(t *testing.T) {
			handler := MCPAuthMiddleware("admin-token", stubParentVerifier{err: tc.err}, okHandler)
			rec := httptest.NewRecorder()
			req := newAuthedRequest(http.MethodPost, "/mcp", strings.NewReader(`{}`), "tars_pt1.p1.deadbeef")
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", rec.Code)
			}
			if got := rec.Header().Get("WWW-Authenticate"); got == "" {
				t.Fatal("missing WWW-Authenticate header on 401")
			}
		})
	}
}

type countingGetTaskStore struct {
	*store.MemoryStore
	mu    sync.Mutex
	calls map[string]int
}

func (c *countingGetTaskStore) GetTask(ctx context.Context, taskID string) (*store.Task, error) {
	c.mu.Lock()
	c.calls[taskID]++
	c.mu.Unlock()
	return c.MemoryStore.GetTask(ctx, taskID)
}

func (c *countingGetTaskStore) getCount(taskID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[taskID]
}

func TestWaitForTasksSkipsTerminalChildrenOnSubsequentPolls(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	cfg.PollIntervalSeconds = 0.05
	memStore := &countingGetTaskStore{
		MemoryStore: store.NewMemoryStore(),
		calls:       make(map[string]int),
	}
	src := &StaticProfileSource{
		Profiles: map[string]*v1alpha1.AgentProfile{
			"orchestrator": metaOrchestratorProfile("orchestrator", 3, "k8s-gitops"),
			"k8s-gitops":   workerProfile("k8s-gitops"),
		},
	}

	var seq atomic.Int64
	engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(), &mockHandsProvider{},
		WithProfileSource(src),
		WithTaskIDGenerator(func() (string, error) {
			return "wt00000" + string(rune('0'+seq.Add(1))), nil
		}),
	)

	ctx := context.Background()
	parent, err := engine.SubmitTask(ctx, SubmitTaskRequest{Prompt: "root", Profile: "orchestrator"})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	_, _ = memStore.MarkClaimingHands(ctx, parent.TaskID, "", "", now)
	_, _ = memStore.MarkRunning(ctx, parent.TaskID, "", "agy-brain-"+parent.TaskID, now)

	cDone, err := engine.SpawnChildTask(ctx, parent.TaskID, SubmitTaskRequest{Profile: "k8s-gitops", Prompt: "already done"})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = memStore.MarkTerminal(ctx, cDone.TaskID, store.StatusSucceeded, now, "", nil, nil)

	cActive, err := engine.SpawnChildTask(ctx, parent.TaskID, SubmitTaskRequest{Profile: "k8s-gitops", Prompt: "still active"})
	if err != nil {
		t.Fatal(err)
	}

	caller := &MCPCaller{
		IsAdmin:      false,
		ParentTaskID: parent.TaskID,
	}

	res, err := engine.WaitForTasks(ctx, caller, []string{cDone.TaskID, cActive.TaskID}, 220*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if res.Completed || !res.TimedOut {
		t.Fatalf("expected timed_out=true completed=false, got %+v", res)
	}
	if got := memStore.getCount(cDone.TaskID); got != 1 {
		t.Fatalf("already-terminal child GetTask calls = %d, want 1 (only initial AuthorizeTaskAccess check)", got)
	}
	if got := memStore.getCount(cActive.TaskID); got < 2 {
		t.Fatalf("active child GetTask calls = %d, want >= 2 across polls", got)
	}
}
