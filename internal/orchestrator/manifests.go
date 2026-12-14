package orchestrator

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
	"github.com/b0bby31/tars/pkg/contract"
)

const (
	// ManagedByLabel identifies Kubernetes resources managed by tars-orchestrator.
	ManagedByLabel = "tars-orchestrator"
	// BrainRunnerBin is the entrypoint binary path inside the Brain container.
	BrainRunnerBin = "/usr/local/bin/tars-brain-runner"
)

// BuildMCPConfig builds the isolated MCP client configuration targeting a single Hands Sandbox.
func BuildMCPConfig(
	routerURL string,
	handsSandboxID string,
	sandboxNamespace string,
	sandboxPort int,
	mcpPath string,
) contract.MCPConfig {
	normalizedPath := ensureLeadingSlash(mcpPath)
	return contract.MCPConfig{
		MCPServers: map[string]contract.MCPServer{
			"sandbox": {
				ServerURL: strings.TrimRight(routerURL, "/") + normalizedPath,
				Headers: map[string]string{
					"X-Sandbox-ID":        handsSandboxID,
					"X-Sandbox-Namespace": sandboxNamespace,
					"X-Sandbox-Port":      strconv.Itoa(sandboxPort),
				},
			},
		},
	}
}

// BuildOrchestratorMCPConfig builds the MCP client configuration connecting a
// Meta-Orchestrator Brain Job to tars-orchestrator's /mcp endpoint. The scoped
// Bearer token is delivered separately via an ephemeral Job-owned Secret so it
// is never stored in plaintext inside the ConfigMap.
func BuildOrchestratorMCPConfig(orchestratorURL string) contract.MCPConfig {
	return contract.MCPConfig{
		MCPServers: map[string]contract.MCPServer{
			"tars": {
				ServerURL: strings.TrimRight(orchestratorURL, "/") + "/mcp",
			},
		},
	}
}

// BuildTaskMCPTokenSecret builds an ephemeral Secret holding a parent task's
// scoped MCP Bearer token, owned by the Brain batch/v1 Job for GC.
func BuildTaskMCPTokenSecret(
	secretName string,
	namespace string,
	taskID string,
	token string,
	ownerJob *batchv1.Job,
) *corev1.Secret {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretName,
			Namespace: namespace,
			Labels: map[string]string{
				"task-id":                      taskID,
				"app.kubernetes.io/managed-by": ManagedByLabel,
			},
		},
		Type: corev1.SecretTypeOpaque,
		StringData: map[string]string{
			contract.MCPTokenFile: token,
		},
	}
	if ownerJob != nil {
		secret.OwnerReferences = []metav1.OwnerReference{
			{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               ownerJob.Name,
				UID:                ownerJob.UID,
				Controller:         ptr(true),
				BlockOwnerDeletion: ptr(true),
			},
		}
	}
	return secret
}

// BuildTaskInstruction builds the task prompt passed to the Brain Job agent.
func BuildTaskInstruction(prompt, branchPrefix, taskID, workspaceDir string) string {
	if strings.TrimSpace(workspaceDir) == "" {
		workspaceDir = "/workspace/repo"
	}
	return fmt.Sprintf(
		"Using ONLY the 'sandbox' MCP tools on %s: "+
			"1) pull latest main, 2) create branch %s/%s, "+
			"3) implement: %s, 4) validate manifests offline "+
			"(e.g. kubectl --dry-run=client / kustomize / helm), "+
			"5) commit, push, and open a Pull Request with `gh pr create`.",
		workspaceDir, branchPrefix, taskID, prompt,
	)
}

// TaskConfigFiles is the per-task Brain Contract content mounted at /task-cfg.
type TaskConfigFiles struct {
	MCP          contract.MCPConfig
	Policy       string
	Capabilities contract.Capabilities
	// Skills is written as skills.json when non-nil and non-empty.
	Skills *contract.SkillsManifest
	// OutputSchema is written as output_schema.json when non-empty.
	OutputSchema json.RawMessage
}

// DefaultCapabilities is the lockdown used when no profile narrows it: local
// and web tools disabled, all sandbox MCP tools allowed.
func DefaultCapabilities() contract.Capabilities {
	return contract.Capabilities{
		DisableLocalTools:    true,
		DisableWebTools:      true,
		DisableSlashCommands: true,
		AllowedTools:         []string{"mcp(sandbox/*)"},
	}
}

// BuildTaskConfigMap builds the task ConfigMap with default capabilities and
// no output schema. See BuildTaskConfigMapForTask.
func BuildTaskConfigMap(
	cmName string,
	namespace string,
	taskID string,
	mcpCfg contract.MCPConfig,
	policyMarkdown string,
	ownerJob *batchv1.Job,
) (*corev1.ConfigMap, error) {
	return BuildTaskConfigMapForTask(cmName, namespace, taskID, TaskConfigFiles{
		MCP:          mcpCfg,
		Policy:       policyMarkdown,
		Capabilities: DefaultCapabilities(),
	}, ownerJob)
}

// BuildTaskConfigMapForTask builds the ephemeral /task-cfg ConfigMap carrying
// the Brain Contract (mcp_config.json, capabilities.json, POLICY.md, GEMINI.md
// for agy, and optional output_schema.json), optionally owned by the Brain
// batch/v1 Job for automatic garbage collection.
func BuildTaskConfigMapForTask(
	cmName string,
	namespace string,
	taskID string,
	files TaskConfigFiles,
	ownerJob *batchv1.Job,
) (*corev1.ConfigMap, error) {
	if err := files.MCP.Validate(); err != nil {
		return nil, fmt.Errorf("validate mcp_config: %w", err)
	}
	mcpJSON, err := json.MarshalIndent(files.MCP, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal mcp_config.json: %w", err)
	}
	if err := files.Capabilities.Validate(); err != nil {
		return nil, fmt.Errorf("validate capabilities: %w", err)
	}
	capsJSON, err := json.MarshalIndent(files.Capabilities, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal capabilities.json: %w", err)
	}
	hasInlinePolicy := strings.TrimSpace(files.Policy) != ""
	hasPolicyFrom := files.Skills != nil && files.Skills.PolicyFrom != nil
	data := map[string]string{
		contract.MCPConfigFile:    string(mcpJSON),
		contract.CapabilitiesFile: string(capsJSON),
	}
	// Omitting POLICY.md/GEMINI.md when policyFrom is active relies on a
	// Milestone 3+ tars-brain-runner image that resolves policyFrom via skills.json.
	if hasInlinePolicy || !hasPolicyFrom {
		data[contract.PolicyFile] = files.Policy
		data["GEMINI.md"] = files.Policy // agy reads its policy from GEMINI.md
	}
	if files.Skills != nil && (len(files.Skills.Skills) > 0 || files.Skills.PolicyFrom != nil) {
		if err := files.Skills.Validate(); err != nil {
			return nil, fmt.Errorf("validate skills: %w", err)
		}
		skillsJSON, err := json.MarshalIndent(files.Skills, "", "  ")
		if err != nil {
			return nil, fmt.Errorf("marshal skills.json: %w", err)
		}
		data[contract.SkillsFile] = string(skillsJSON)
	}
	if len(files.OutputSchema) > 0 {
		var schema bytes.Buffer
		if err := json.Indent(&schema, files.OutputSchema, "", "  "); err != nil {
			return nil, fmt.Errorf("output schema is not valid JSON: %w", err)
		}
		data[contract.OutputSchemaFile] = schema.String()
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cmName,
			Namespace: namespace,
			Labels: map[string]string{
				"task-id":                      taskID,
				"app.kubernetes.io/managed-by": ManagedByLabel,
			},
		},
		Data: data,
	}

	if ownerJob != nil {
		cm.OwnerReferences = []metav1.OwnerReference{
			{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               ownerJob.Name,
				UID:                ownerJob.UID,
				Controller:         ptr(true),
				BlockOwnerDeletion: ptr(true),
			},
		}
	}

	return cm, nil
}

// SkillPackMount binds a resolved SkillPack CR name to its volume source.
type SkillPackMount struct {
	Name   string                   `json:"name"`
	Source v1alpha1.SkillPackSource `json:"source"`
}

// BrainSettings are the per-profile Brain container settings.
type BrainSettings struct {
	Image  string
	Model  string
	Effort string
	// OAuthSecretName is mounted at /oauth-seed for seed-home (brain.auth.secretMount).
	OAuthSecretName string
	// EnvSecretName, when set, is injected into the agy container with envFrom
	// (brain.auth.secretEnvRef, e.g. API keys).
	EnvSecretName string
	// SkillPacks are mounted read-only under /skill-packs/<name> on the seed-home
	// initContainer ONLY so the Brain container only receives declared skills.
	SkillPacks []SkillPackMount
	// MCPTokenSecretName holds the task-scoped Bearer token mounted read-only at
	// /task-secret on seed-home only so seed-home injects it into ~/.gemini/config/mcp_config.json.
	MCPTokenSecretName string
	// Depth is the task tree depth (0 for top-level tasks, 1 for spawned children).
	Depth int
	// IsMetaOrchestrator selects orchestrator network/pod labels (role=orchestrator, depth=0).
	IsMetaOrchestrator bool
}

// DefaultBrainSettings returns the Brain settings from orchestrator config.
func DefaultBrainSettings(cfg Config) BrainSettings {
	return BrainSettings{
		Image:           cfg.BrainImage,
		Model:           cfg.BrainModel,
		Effort:          cfg.BrainEffort,
		OAuthSecretName: cfg.OAuthSecretName,
	}
}

// BuildBrainJob builds the Brain Job with DefaultBrainSettings.
func BuildBrainJob(
	cfg Config,
	taskID string,
	brainName string,
	cmName string,
	taskInstruction string,
	timeoutSeconds int,
) *batchv1.Job {
	return BuildBrainJobWithSettings(cfg, DefaultBrainSettings(cfg), taskID, brainName, cmName, taskInstruction, timeoutSeconds)
}

// BuildBrainJobWithSettings builds a restricted PSA-compliant batch/v1 Job
// manifest for an ephemeral Brain pod.
func BuildBrainJobWithSettings(
	cfg Config,
	brain BrainSettings,
	taskID string,
	brainName string,
	cmName string,
	taskInstruction string,
	timeoutSeconds int,
) *batchv1.Job {
	activeDeadlineSeconds := int64(timeoutSeconds + cfg.SafetyTTLBufferSeconds)
	ttlSecondsAfterFinished := int32(max(cfg.BrainJobTTLSeconds, cfg.SafetyTTLBufferSeconds, 60))
	backoffLimit := int32(0)

	roleLabel := "brain"
	if brain.IsMetaOrchestrator {
		roleLabel = "orchestrator"
	}
	depth := brain.Depth
	if depth < 0 {
		depth = 0
	}
	depthLabel := strconv.Itoa(depth)
	labels := map[string]string{
		"task-id":                      taskID,
		"role":                         roleLabel,
		"depth":                        depthLabel,
		"app.kubernetes.io/managed-by": ManagedByLabel,
	}

	containerSecurity := &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr(false),
		ReadOnlyRootFilesystem:   ptr(true),
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
	}

	agyEnv := []corev1.EnvVar{
		{Name: "HOME", Value: "/home/agy"},
		{Name: "TASK_PROMPT", Value: taskInstruction},
		{Name: "AGY_PRINT_TIMEOUT", Value: fmt.Sprintf("%ds", timeoutSeconds)},
	}
	if brain.Model != "" {
		agyEnv = append(agyEnv, corev1.EnvVar{Name: "AGY_MODEL", Value: brain.Model})
	}
	if brain.Effort != "" {
		agyEnv = append(agyEnv, corev1.EnvVar{Name: "AGY_EFFORT", Value: brain.Effort})
	}
	var agyEnvFrom []corev1.EnvFromSource
	if brain.EnvSecretName != "" {
		agyEnvFrom = append(agyEnvFrom, corev1.EnvFromSource{
			SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: brain.EnvSecretName}},
		})
	}

	// /oauth-seed exists only for profiles that mount OAuth state; API-key
	// (secretEnvRef) profiles get no OAuth secret at all. seed-home treats a
	// missing /oauth-seed as "nothing to seed".
	seedMounts := []corev1.VolumeMount{{Name: "agy-home", MountPath: "/home/agy"}}
	volumes := []corev1.Volume{
		{Name: "agy-home", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
	}
	if brain.OAuthSecretName != "" {
		seedMounts = append(seedMounts, corev1.VolumeMount{Name: "oauth-seed", MountPath: "/oauth-seed", ReadOnly: true})
		volumes = append(volumes, corev1.Volume{
			Name:         "oauth-seed",
			VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: brain.OAuthSecretName}},
		})
	}
	seedMounts = append(seedMounts,
		corev1.VolumeMount{Name: "task-cfg", MountPath: "/task-cfg", ReadOnly: true},
		corev1.VolumeMount{Name: "tmp", MountPath: "/tmp"},
	)
	volumes = append(volumes, corev1.Volume{
		Name: "task-cfg",
		VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: cmName},
		}},
	})
	if brain.MCPTokenSecretName != "" {
		seedMounts = append(seedMounts, corev1.VolumeMount{
			Name:      "task-secret",
			MountPath: contract.TaskSecretDir,
			ReadOnly:  true,
		})
		volumes = append(volumes, corev1.Volume{
			Name:         "task-secret",
			VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: brain.MCPTokenSecretName}},
		})
	}
	if len(brain.SkillPacks) > 0 {
		packs := append([]SkillPackMount(nil), brain.SkillPacks...)
		sort.Slice(packs, func(i, j int) bool { return packs[i].Name < packs[j].Name })
		seenPacks := make(map[string]bool, len(packs))
		idx := 0
		for _, pack := range packs {
			if pack.Name == "" || seenPacks[pack.Name] {
				continue
			}
			seenPacks[pack.Name] = true
			var src corev1.VolumeSource
			switch {
			case pack.Source.OCI != nil:
				src = corev1.VolumeSource{
					Image: &corev1.ImageVolumeSource{
						Reference:  pack.Source.OCI.Reference,
						PullPolicy: corev1.PullPolicy(pack.Source.OCI.PullPolicy),
					},
				}
			case pack.Source.ConfigMapRef != nil:
				src = corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{
							Name: pack.Source.ConfigMapRef.Name,
						},
					},
				}
			default:
				continue
			}
			volName := fmt.Sprintf("skillpack-%d", idx)
			idx++
			volumes = append(volumes, corev1.Volume{Name: volName, VolumeSource: src})
			seedMounts = append(seedMounts, corev1.VolumeMount{
				Name:      volName,
				MountPath: path.Join(contract.SkillPacksDir, pack.Name),
				ReadOnly:  true,
			})
		}
	}
	if cfg.BrainOutputFormat != "" {
		agyEnv = append(agyEnv, corev1.EnvVar{Name: "AGY_OUTPUT_FORMAT", Value: cfg.BrainOutputFormat})
	}

	return &batchv1.Job{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "batch/v1",
			Kind:       "Job",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      brainName,
			Namespace: cfg.OrchestratorNamespace,
			Labels:    cloneLabels(labels),
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			ActiveDeadlineSeconds:   &activeDeadlineSeconds,
			TTLSecondsAfterFinished: &ttlSecondsAfterFinished,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: cloneLabels(labels),
				},
				Spec: corev1.PodSpec{
					AutomountServiceAccountToken: ptr(false),
					RestartPolicy:                corev1.RestartPolicyNever,
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot: ptr(true),
						RunAsUser:    ptr(cfg.BrainRunAsUser),
						RunAsGroup:   ptr(cfg.BrainRunAsGroup),
						FSGroup:      ptr(cfg.BrainRunAsGroup),
						SeccompProfile: &corev1.SeccompProfile{
							Type: corev1.SeccompProfileTypeRuntimeDefault,
						},
					},
					InitContainers: []corev1.Container{
						{
							Name:            "seed-home",
							Image:           brain.Image,
							Command:         []string{BrainRunnerBin, "seed-home"},
							Env:             []corev1.EnvVar{{Name: "HOME", Value: "/home/agy"}},
							SecurityContext: containerSecurity.DeepCopy(),
							VolumeMounts:    seedMounts,
						},
					},
					Containers: []corev1.Container{
						{
							Name:            "agy",
							Image:           brain.Image,
							Command:         []string{BrainRunnerBin, "run"},
							Env:             agyEnv,
							EnvFrom:         agyEnvFrom,
							SecurityContext: containerSecurity.DeepCopy(),
							VolumeMounts: []corev1.VolumeMount{
								{Name: "agy-home", MountPath: "/home/agy"},
								{Name: "tmp", MountPath: "/tmp"},
								// Read-only Brain Contract (output_schema.json for --json-schema).
								{Name: "task-cfg", MountPath: "/task-cfg", ReadOnly: true},
							},
						},
					},
					Volumes: volumes,
				},
			},
		},
	}
}

func cloneLabels(src map[string]string) map[string]string {
	out := make(map[string]string, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func ptr[T any](v T) *T {
	return &v
}
