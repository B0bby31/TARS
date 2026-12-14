package orchestrator

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
	"github.com/b0bby31/tars/pkg/contract"
)

func TestMetaOrchestratorLifecycleAndConcurrencyPartitioning(t *testing.T) {
	cfg := makeEngineTestConfig(t)
	cfg.MaxConcurrentTasks = 1 // critical: parent must NOT starve its worker child
	cfg.OrchestratorURL = "http://tars-orchestrator.agent-orchestrator.svc.cluster.local:8080"

	memStore := store.NewMemoryStore()
	kube := fake.NewSimpleClientset()

	jobsByID := map[string]*batchv1.Job{}
	cmsByID := map[string]*corev1.ConfigMap{}
	kube.PrependReactor("create", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
		j := a.(k8stesting.CreateAction).GetObject().(*batchv1.Job).DeepCopy()
		jobsByID[j.Labels["task-id"]] = j
		return false, nil, nil
	})
	kube.PrependReactor("create", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		cm := a.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap).DeepCopy()
		cmsByID[cm.Labels["task-id"]] = cm
		return false, nil, nil
	})

	hands := &mockHandsProvider{sandboxID: "worker-sb-1", readOnly: false}
	src := &StaticProfileSource{
		Profiles: map[string]*v1alpha1.AgentProfile{
			"orchestrator": metaOrchestratorProfile("orchestrator", 3, "k8s-gitops", "security-reviewer"),
			"k8s-gitops":   workerProfile("k8s-gitops"),
		},
	}

	var idSeq atomic.Int64
	engine := NewEngine(cfg, memStore, kube, hands,
		WithProfileSource(src),
		WithTaskIDGenerator(func() (string, error) {
			n := idSeq.Add(1)
			return "meta000" + string(rune('0'+n)), nil
		}),
	)

	ctx := context.Background()
	parent, err := engine.SubmitTask(ctx, SubmitTaskRequest{Prompt: "Ship feature X", Profile: "orchestrator"})
	if err != nil {
		t.Fatal(err)
	}
	engine.processQueuedTask(ctx, parent.TaskID)

	gotParent, err := memStore.GetTask(ctx, parent.TaskID)
	if err != nil || gotParent.Status != store.StatusRunning {
		t.Fatalf("parent status = %s (%s), err=%v", gotParent.Status, gotParent.ErrorMessage, err)
	}
	if gotParent.HandsClaimName != "" || gotParent.HandsSandboxID != "" {
		t.Fatalf("hands-free parent unexpectedly claimed Hands: %+v", gotParent)
	}
	if hands.claimReq != (ClaimRequest{}) {
		t.Fatalf("HandsProvider.Claim called for hands.provider=none: %+v", hands.claimReq)
	}

	// Verify Job labels match CiliumNetworkPolicy selector (role=orchestrator, depth="0")
	// and prompt avoids sandbox MCP instructions.
	parentJob := jobsByID[parent.TaskID]
	if parentJob == nil {
		t.Fatal("missing parent Job")
	}
	if parentJob.Spec.Template.Labels["role"] != "orchestrator" || parentJob.Spec.Template.Labels["depth"] != "0" {
		t.Fatalf("parent pod labels = %v", parentJob.Spec.Template.Labels)
	}
	agyEnv := map[string]string{}
	for _, ev := range parentJob.Spec.Template.Spec.Containers[0].Env {
		agyEnv[ev.Name] = ev.Value
	}
	if agyEnv["TASK_PROMPT"] != "Ship feature X" {
		t.Fatalf("TASK_PROMPT = %q, want raw prompt", agyEnv["TASK_PROMPT"])
	}

	// Verify /task-cfg mcp_config.json points at orchestrator /mcp with scoped parent token
	// and capabilities.json enables mcp(tars/*).
	parentCM := cmsByID[parent.TaskID]
	if parentCM == nil {
		t.Fatal("missing parent ConfigMap")
	}
	var mcpCfg contract.MCPConfig
	if err := json.Unmarshal([]byte(parentCM.Data[contract.MCPConfigFile]), &mcpCfg); err != nil {
		t.Fatal(err)
	}
	tarsSrv, ok := mcpCfg.MCPServers["tars"]
	if !ok || tarsSrv.ServerURL != cfg.OrchestratorURL+"/mcp" {
		t.Fatalf("tars MCP server = %+v", mcpCfg)
	}
	if !strings.HasPrefix(tarsSrv.Headers["Authorization"], "Bearer "+parentTokenPrefix) {
		t.Fatalf("Authorization header missing scoped parent token: %q", tarsSrv.Headers["Authorization"])
	}
	var caps contract.Capabilities
	if err := json.Unmarshal([]byte(parentCM.Data[contract.CapabilitiesFile]), &caps); err != nil {
		t.Fatal(err)
	}
	if len(caps.AllowedTools) != 1 || caps.AllowedTools[0] != "mcp(tars/*)" {
		t.Fatalf("capabilities allowedTools = %v", caps.AllowedTools)
	}

	// With MaxConcurrentTasks=1 and parent Running in hands-free partition, a spawned
	// Hands worker child MUST still be admitted and reach Running immediately.
	child, err := engine.SpawnChildTask(ctx, parent.TaskID, SubmitTaskRequest{
		Profile: "k8s-gitops",
		Prompt:  "Implement part 1",
	})
	if err != nil {
		t.Fatal(err)
	}
	engine.processQueuedTask(ctx, child.TaskID)

	gotChild, err := memStore.GetTask(ctx, child.TaskID)
	if err != nil || gotChild.Status != store.StatusRunning {
		t.Fatalf("child failed to run concurrently while parent holds hands-free slot: status=%s err=%q", gotChild.Status, gotChild.ErrorMessage)
	}
	childJob := jobsByID[child.TaskID]
	if childJob.Spec.Template.Labels["role"] != "brain" || childJob.Spec.Template.Labels["depth"] != "1" {
		t.Fatalf("child pod labels = %v", childJob.Spec.Template.Labels)
	}

	// Hands-free cleanup skips DeleteClaim, while worker cleanup deletes its claim.
	if ok := engine.cleanupTaskResources(ctx, gotParent); !ok {
		t.Fatal("parent cleanup returned false")
	}
	if hands.hasDeletedClaim(cfg.SandboxNamespace, "agy-hands-"+gotParent.TaskID) {
		t.Fatal("cleanup unexpectedly called DeleteClaim for hands-free parent")
	}
	if ok := engine.cleanupTaskResources(ctx, gotChild); !ok {
		t.Fatal("child cleanup returned false")
	}
	if !hands.hasDeletedClaim(cfg.SandboxNamespace, gotChild.HandsClaimName) {
		t.Fatal("child cleanup did not delete Hands claim")
	}
}

func TestCascadeCancellationAndReconcileTermination(t *testing.T) {
	src := &StaticProfileSource{
		Profiles: map[string]*v1alpha1.AgentProfile{
			"orchestrator": metaOrchestratorProfile("orchestrator", 3, "k8s-gitops"),
			"k8s-gitops":   workerProfile("k8s-gitops"),
		},
	}

	t.Run("parent timeout in reconciler cascade-cancels active child", func(t *testing.T) {
		cfg := makeEngineTestConfig(t)
		memStore := store.NewMemoryStore()
		kube := fake.NewSimpleClientset()
		hands := &mockHandsProvider{sandboxID: "sb-1"}
		var seq atomic.Int64
		engine := NewEngine(cfg, memStore, kube, hands,
			WithProfileSource(src),
			WithTaskIDGenerator(func() (string, error) {
				return "to00000" + string(rune('0'+seq.Add(1))), nil
			}),
		)

		ctx := context.Background()
		parent, err := engine.SubmitTask(ctx, SubmitTaskRequest{Prompt: "parent", Profile: "orchestrator"})
		if err != nil {
			t.Fatal(err)
		}
		engine.processQueuedTask(ctx, parent.TaskID)

		child, err := engine.SpawnChildTask(ctx, parent.TaskID, SubmitTaskRequest{Profile: "k8s-gitops", Prompt: "child"})
		if err != nil {
			t.Fatal(err)
		}
		engine.processQueuedTask(ctx, child.TaskID)

		// Create failed/deadline-exceeded parent pod & job in fake kube.
		parentPod := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-"+parent.TaskID+"-pod", parent.TaskID, corev1.PodFailed)
		parentPod.Labels["role"] = "orchestrator"
		parentPod.Labels["depth"] = "0"
		if _, err := kube.CoreV1().Pods(cfg.OrchestratorNamespace).Create(ctx, parentPod, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		pJob, err := kube.BatchV1().Jobs(cfg.OrchestratorNamespace).Get(ctx, "agy-brain-"+parent.TaskID, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		pJob.Status.Conditions = []batchv1.JobCondition{{
			Type:   batchv1.JobFailed,
			Status: corev1.ConditionTrue,
			Reason: "DeadlineExceeded",
		}}
		if _, err := kube.BatchV1().Jobs(cfg.OrchestratorNamespace).UpdateStatus(ctx, pJob, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}

		if err := engine.ReconcileOnce(ctx); err != nil {
			t.Fatal(err)
		}

		gotParent, _ := memStore.GetTask(ctx, parent.TaskID)
		gotChild, _ := memStore.GetTask(ctx, child.TaskID)
		if gotParent.Status != store.StatusTimedOut {
			t.Fatalf("parent status = %s, want TimedOut", gotParent.Status)
		}
		if gotChild.Status != store.StatusCancelled {
			t.Fatalf("child status = %s, want Cancelled via cascade", gotChild.Status)
		}
		if !hands.hasDeletedClaim(cfg.SandboxNamespace, gotChild.HandsClaimName) {
			t.Fatal("child Hands claim was not deleted on parent timeout cascade")
		}
	})

	t.Run("orphan child whose parent failed before restart is cancelled on ReconcileOnce", func(t *testing.T) {
		cfg := makeEngineTestConfig(t)
		memStore := store.NewMemoryStore()
		hands := &mockHandsProvider{sandboxID: "sb-orphan"}
		engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(), hands, WithProfileSource(src))

		ctx := context.Background()
		now := time.Now().UTC()
		parentID := "deadparent"
		if err := memStore.CreateTask(ctx, &store.Task{
			TaskID: parentID, Profile: "orchestrator", Status: store.StatusFailed,
			Prompt: "p", BranchPrefix: "feat", TimeoutSeconds: 60, CreatedAt: now, FinishedAt: &now,
		}); err != nil {
			t.Fatal(err)
		}
		if err := memStore.CreateTask(ctx, &store.Task{
			TaskID: "orphan01", ParentTaskID: &parentID, Depth: 1, Profile: "k8s-gitops",
			Status: store.StatusRunning, Prompt: "c", BranchPrefix: "feat", TimeoutSeconds: 60,
			HandsClaimName: "agy-hands-orphan01", HandsNamespace: cfg.SandboxNamespace, CreatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}

		if err := engine.ReconcileOnce(ctx); err != nil {
			t.Fatal(err)
		}
		orphan, _ := memStore.GetTask(ctx, "orphan01")
		if orphan.Status != store.StatusCancelled {
			t.Fatalf("orphan status = %s, want Cancelled", orphan.Status)
		}
	})
}

func TestGetTaskTreeHTTP(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	memStore := store.NewMemoryStore()
	src := &StaticProfileSource{
		Profiles: map[string]*v1alpha1.AgentProfile{
			"orchestrator": metaOrchestratorProfile("orchestrator", 4, "k8s-gitops", "security-reviewer"),
			"k8s-gitops":   workerProfile("k8s-gitops"),
		},
	}
	var seq atomic.Int64
	engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(), &mockHandsProvider{},
		WithProfileSource(src),
		WithTaskIDGenerator(func() (string, error) {
			return "tree000" + string(rune('0'+seq.Add(1))), nil
		}),
	)
	srv := httptest.NewServer(NewServer(cfg, engine, memStore, engine.Metrics(), WithProfileLister(engine)))
	defer srv.Close()

	ctx := context.Background()
	parent, err := engine.SubmitTask(ctx, SubmitTaskRequest{Prompt: "root goal", Profile: "orchestrator"})
	if err != nil {
		t.Fatal(err)
	}
	c1, err := engine.SpawnChildTask(ctx, parent.TaskID, SubmitTaskRequest{Profile: "k8s-gitops", Prompt: "child 1"})
	if err != nil {
		t.Fatal(err)
	}
	c2, err := engine.SpawnChildTask(ctx, parent.TaskID, SubmitTaskRequest{Profile: "k8s-gitops", Prompt: "child 2"})
	if err != nil {
		t.Fatal(err)
	}

	resp, err := http.DefaultClient.Do(newAuthedRequest(http.MethodGet, srv.URL+"/v1/tasks/"+parent.TaskID+"/tree", nil, cfg.APIToken))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /tree status = %d, want 200", resp.StatusCode)
	}
	var tree TaskTreeNode
	if err := json.NewDecoder(resp.Body).Decode(&tree); err != nil {
		t.Fatal(err)
	}
	if tree.Task.TaskID != parent.TaskID || len(tree.Children) != 2 {
		t.Fatalf("unexpected tree: %+v", tree)
	}
	if tree.Children[0].Task.TaskID != c1.TaskID || tree.Children[1].Task.TaskID != c2.TaskID {
		t.Fatalf("unexpected children: %+v", tree.Children)
	}

	notFoundResp, err := http.DefaultClient.Do(newAuthedRequest(http.MethodGet, srv.URL+"/v1/tasks/nonexistent/tree", nil, cfg.APIToken))
	if err != nil {
		t.Fatal(err)
	}
	notFoundResp.Body.Close()
	if notFoundResp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /tree nonexistent = %d, want 404", notFoundResp.StatusCode)
	}
}
