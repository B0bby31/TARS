package orchestrator

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/b0bby31/tars/pkg/contract"
)

func defaultTestConfig() Config {
	cfg, err := LoadConfig(func(string) string { return "" })
	if err != nil {
		panic(err)
	}
	return cfg
}

func TestBuildMCPConfigStripsTrailingSlashAndSetsHeaders(t *testing.T) {
	cfg := BuildMCPConfig(
		"http://sandbox-router.agent-sandbox-system.svc.cluster.local:8080/",
		"warm-pool-abc123",
		"agent-sandboxes",
		8000,
		"/mcp",
	)

	sandboxCfg, ok := cfg.MCPServers["sandbox"]
	if !ok {
		t.Fatal("missing sandbox MCPServer entry")
	}
	wantURL := "http://sandbox-router.agent-sandbox-system.svc.cluster.local:8080/mcp"
	if sandboxCfg.ServerURL != wantURL {
		t.Fatalf("ServerURL = %q, want %q", sandboxCfg.ServerURL, wantURL)
	}
	wantHeaders := map[string]string{
		"X-Sandbox-ID":        "warm-pool-abc123",
		"X-Sandbox-Namespace": "agent-sandboxes",
		"X-Sandbox-Port":      "8000",
	}
	if !reflect.DeepEqual(sandboxCfg.Headers, wantHeaders) {
		t.Fatalf("Headers = %v, want %v", sandboxCfg.Headers, wantHeaders)
	}
}

func TestBuildMCPConfigAndInstructionSupportAlternativeHands(t *testing.T) {
	cfg, err := LoadConfig(func(k string) string {
		switch k {
		case "SANDBOX_MCP_PORT":
			return "8080"
		case "SANDBOX_MCP_PATH":
			return "v1/mcp"
		case "SANDBOX_WORKSPACE_DIR":
			return "/home/gem/repo"
		default:
			return ""
		}
	})
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}

	mcpCfg := BuildMCPConfig(
		cfg.SandboxRouterURL,
		"aio-sandbox-1",
		cfg.SandboxNamespace,
		cfg.SandboxMCPPort,
		cfg.SandboxMCPPath,
	)
	if !strings.HasSuffix(mcpCfg.MCPServers["sandbox"].ServerURL, "/v1/mcp") {
		t.Fatalf("ServerURL = %q, expected /v1/mcp suffix", mcpCfg.MCPServers["sandbox"].ServerURL)
	}
	if mcpCfg.MCPServers["sandbox"].Headers["X-Sandbox-Port"] != "8080" {
		t.Fatalf("X-Sandbox-Port = %q, want 8080", mcpCfg.MCPServers["sandbox"].Headers["X-Sandbox-Port"])
	}

	instruction := BuildTaskInstruction("Update deployment", "feat", "abcd1234", cfg.SandboxWorkspaceDir)
	if !strings.Contains(instruction, "/home/gem/repo") {
		t.Fatalf("expected /home/gem/repo in instruction: %q", instruction)
	}
}

func TestBuildTaskConfigMapContainsMCPConfigPolicyAndOwnerReference(t *testing.T) {
	mcpCfg := BuildMCPConfig("http://router:8080", "hands-1", "agent-sandboxes", 8000, "/mcp")
	ownerJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "agy-brain-1234abcd",
			UID:  types.UID("uid-job-1234"),
		},
	}

	cm, err := BuildTaskConfigMap(
		"task-cfg-1234abcd",
		"agent-orchestrator",
		"1234abcd",
		mcpCfg,
		"# Policy\nUse MCP only.\n",
		ownerJob,
	)
	if err != nil {
		t.Fatalf("BuildTaskConfigMap failed: %v", err)
	}

	if cm.Name != "task-cfg-1234abcd" {
		t.Fatalf("Name = %q", cm.Name)
	}
	if cm.Labels["task-id"] != "1234abcd" || cm.Labels["app.kubernetes.io/managed-by"] != ManagedByLabel {
		t.Fatalf("unexpected labels: %v", cm.Labels)
	}

	var decoded contract.MCPConfig
	if err := json.Unmarshal([]byte(cm.Data["mcp_config.json"]), &decoded); err != nil {
		t.Fatalf("unmarshal mcp_config.json: %v", err)
	}
	if !reflect.DeepEqual(decoded, mcpCfg) {
		t.Fatalf("mcp_config mismatch: got %+v, want %+v", decoded, mcpCfg)
	}
	if cm.Data["GEMINI.md"] != "# Policy\nUse MCP only.\n" {
		t.Fatalf("unexpected GEMINI.md: %q", cm.Data["GEMINI.md"])
	}

	if len(cm.OwnerReferences) != 1 {
		t.Fatalf("expected 1 OwnerReference, got %d", len(cm.OwnerReferences))
	}
	ref := cm.OwnerReferences[0]
	if ref.APIVersion != "batch/v1" || ref.Kind != "Job" || ref.Name != "agy-brain-1234abcd" || ref.UID != "uid-job-1234" {
		t.Fatalf("unexpected OwnerReference: %+v", ref)
	}
	if ref.Controller == nil || !*ref.Controller || ref.BlockOwnerDeletion == nil || !*ref.BlockOwnerDeletion {
		t.Fatalf("expected Controller and BlockOwnerDeletion true, got %+v", ref)
	}
}

func TestBuildBrainJobBatchV1AndRestrictedPSS(t *testing.T) {
	cfg := defaultTestConfig()
	instruction := BuildTaskInstruction("Add liveness probe", "feat", "1234abcd", "/workspace/repo")

	job := BuildBrainJob(cfg, "1234abcd", "agy-brain-1234abcd", "task-cfg-1234abcd", instruction, 900)

	if job.APIVersion != "batch/v1" || job.Kind != "Job" {
		t.Fatalf("unexpected TypeMeta: %+v", job.TypeMeta)
	}
	if job.Name != "agy-brain-1234abcd" || job.Namespace != "agent-orchestrator" {
		t.Fatalf("unexpected metadata: %s/%s", job.Namespace, job.Name)
	}
	if *job.Spec.BackoffLimit != 0 {
		t.Fatalf("BackoffLimit = %d, want 0", *job.Spec.BackoffLimit)
	}
	if *job.Spec.ActiveDeadlineSeconds != 1200 {
		t.Fatalf("ActiveDeadlineSeconds = %d, want 1200", *job.Spec.ActiveDeadlineSeconds)
	}
	if *job.Spec.TTLSecondsAfterFinished != 3600 {
		t.Fatalf("TTLSecondsAfterFinished = %d, want 3600", *job.Spec.TTLSecondsAfterFinished)
	}

	podTmpl := job.Spec.Template
	wantLabels := map[string]string{
		"task-id":                      "1234abcd",
		"role":                         "brain",
		"depth":                        "0",
		"app.kubernetes.io/managed-by": ManagedByLabel,
	}
	if !reflect.DeepEqual(podTmpl.Labels, wantLabels) {
		t.Fatalf("pod labels = %v, want %v", podTmpl.Labels, wantLabels)
	}

	podSpec := podTmpl.Spec
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken {
		t.Fatal("expected AutomountServiceAccountToken=false")
	}
	if podSpec.RestartPolicy != corev1.RestartPolicyNever {
		t.Fatalf("RestartPolicy = %s, want Never", podSpec.RestartPolicy)
	}
	if podSpec.SecurityContext == nil ||
		!*podSpec.SecurityContext.RunAsNonRoot ||
		*podSpec.SecurityContext.RunAsUser != 65532 ||
		*podSpec.SecurityContext.RunAsGroup != 65532 ||
		*podSpec.SecurityContext.FSGroup != 65532 ||
		podSpec.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("unexpected pod SecurityContext: %+v", podSpec.SecurityContext)
	}

	initC := podSpec.InitContainers[0]
	if initC.Name != "seed-home" {
		t.Fatalf("initContainer name = %q", initC.Name)
	}
	if !reflect.DeepEqual(initC.Command, []string{BrainRunnerBin, "seed-home"}) {
		t.Fatalf("initContainer command = %v", initC.Command)
	}
	if len(initC.Args) != 0 {
		t.Fatalf("expected no initContainer args, got %v", initC.Args)
	}
	if initC.SecurityContext == nil || *initC.SecurityContext.AllowPrivilegeEscalation || !*initC.SecurityContext.ReadOnlyRootFilesystem {
		t.Fatalf("unexpected initContainer SecurityContext: %+v", initC.SecurityContext)
	}

	mainC := podSpec.Containers[0]
	if mainC.Name != "agy" {
		t.Fatalf("mainContainer name = %q", mainC.Name)
	}
	if !reflect.DeepEqual(mainC.Command, []string{BrainRunnerBin, "run"}) {
		t.Fatalf("mainContainer command = %v", mainC.Command)
	}
	if len(mainC.Args) != 0 {
		t.Fatalf("expected no mainContainer args, got %v", mainC.Args)
	}

	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	rawStr := string(raw)
	if strings.Contains(rawStr, "/bin/sh") || strings.Contains(rawStr, "--dangerously-skip-permissions") {
		t.Fatalf("unexpected shell or bypass flag in job manifest: %s", rawStr)
	}

	volNames := map[string]bool{}
	for _, v := range podSpec.Volumes {
		volNames[v.Name] = true
	}
	if !reflect.DeepEqual(volNames, map[string]bool{
		"agy-home":   true,
		"tmp":        true,
		"oauth-seed": true,
		"task-cfg":   true,
	}) {
		t.Fatalf("unexpected volumes: %v", volNames)
	}
}

func TestBuildBrainJobIncludesOptionalAgyEnv(t *testing.T) {
	cfg, err := LoadConfig(func(k string) string {
		switch k {
		case "BRAIN_MODEL":
			return "gemini-4-neon-high"
		case "BRAIN_EFFORT":
			return "high"
		case "BRAIN_OUTPUT_FORMAT":
			return "json"
		default:
			return ""
		}
	})
	if err != nil {
		t.Fatal(err)
	}

	job := BuildBrainJob(cfg, "efgh5678", "agy-brain-efgh5678", "task-cfg-efgh5678", "Check manifests", 120)
	wantEnv := []corev1.EnvVar{
		{Name: "HOME", Value: "/home/agy"},
		{Name: "TASK_PROMPT", Value: "Check manifests"},
		{Name: "AGY_PRINT_TIMEOUT", Value: "120s"},
		{Name: "AGY_MODEL", Value: "gemini-4-neon-high"},
		{Name: "AGY_EFFORT", Value: "high"},
		{Name: "AGY_OUTPUT_FORMAT", Value: "json"},
	}
	gotEnv := job.Spec.Template.Spec.Containers[0].Env
	if !reflect.DeepEqual(gotEnv, wantEnv) {
		t.Fatalf("env = %+v, want %+v", gotEnv, wantEnv)
	}
}

func TestBuildBrainJobEnforcesMinTTLAfterFinished(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.SafetyTTLBufferSeconds = 0
	cfg.BrainJobTTLSeconds = 0

	job := BuildBrainJob(cfg, "abcd1234", "agy-brain-abcd1234", "task-cfg-abcd1234", "Do work", 60)
	if *job.Spec.ActiveDeadlineSeconds != 60 {
		t.Fatalf("ActiveDeadlineSeconds = %d, want 60", *job.Spec.ActiveDeadlineSeconds)
	}
	if *job.Spec.TTLSecondsAfterFinished != 60 {
		t.Fatalf("TTLSecondsAfterFinished = %d, want 60", *job.Spec.TTLSecondsAfterFinished)
	}
}

func TestBuildBrainJobWithSettingsRoleAndDepthLabels(t *testing.T) {
	cfg := defaultTestConfig()

	cases := []struct {
		name      string
		settings  BrainSettings
		wantRole  string
		wantDepth string
	}{
		{
			name:      "top-level worker depth 0",
			settings:  DefaultBrainSettings(cfg),
			wantRole:  "brain",
			wantDepth: "0",
		},
		{
			name: "spawned child worker depth 1",
			settings: func() BrainSettings {
				s := DefaultBrainSettings(cfg)
				s.Depth = 1
				return s
			}(),
			wantRole:  "brain",
			wantDepth: "1",
		},
		{
			name: "meta-orchestrator depth 0",
			settings: func() BrainSettings {
				s := DefaultBrainSettings(cfg)
				s.Depth = 0
				s.IsMetaOrchestrator = true
				return s
			}(),
			wantRole:  "orchestrator",
			wantDepth: "0",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			job := BuildBrainJobWithSettings(cfg, tc.settings, "t1234", "agy-brain-t1234", "task-cfg-t1234", "prompt", 60)
			for _, lbls := range []map[string]string{job.Labels, job.Spec.Template.Labels} {
				if lbls["role"] != tc.wantRole || lbls["depth"] != tc.wantDepth {
					t.Fatalf("labels = %v, want role=%s depth=%s", lbls, tc.wantRole, tc.wantDepth)
				}
			}
		})
	}
}
