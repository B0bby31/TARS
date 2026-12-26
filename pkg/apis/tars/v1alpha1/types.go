// Package v1alpha1 defines the configuration CRD types for tars.io/v1alpha1.
package v1alpha1

import "encoding/json"

const (
	// GroupName is the Kubernetes API group for TARS configuration CRDs.
	GroupName = "tars.io"
	// Version is the API version for TARS configuration CRDs.
	Version = "v1alpha1"
	// APIVersion is the combined group/version string.
	APIVersion = GroupName + "/" + Version

	// KindAgentProfile is the Kubernetes resource kind for AgentProfile.
	KindAgentProfile = "AgentProfile"
	// KindSkillPack is the Kubernetes resource kind for SkillPack.
	KindSkillPack = "SkillPack"
)

// TypeMeta describes an object's API version and kind.
type TypeMeta struct {
	APIVersion string `json:"apiVersion,omitempty"`
	Kind       string `json:"kind,omitempty"`
}

// ObjectMeta holds minimal Kubernetes object metadata.
type ObjectMeta struct {
	Name        string            `json:"name"`
	Namespace   string            `json:"namespace,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// SkillPack declares a reusable set of skills or persona policy files.
type SkillPack struct {
	TypeMeta
	Metadata ObjectMeta    `json:"metadata"`
	Spec     SkillPackSpec `json:"spec"`
}

// SkillPackSpec defines the source and metadata of a SkillPack.
type SkillPackSpec struct {
	Description string          `json:"description,omitempty"`
	Source      SkillPackSource `json:"source"`
}

// SkillPackSource selects how the SkillPack is mounted into Brain pods.
type SkillPackSource struct {
	OCI          *OCISource    `json:"oci,omitempty"`
	ConfigMapRef *ConfigMapRef `json:"configMapRef,omitempty"`
}

// OCISource mounts an immutable OCI artifact via Kubernetes ImageVolume.
type OCISource struct {
	Reference  string `json:"reference"`
	PullPolicy string `json:"pullPolicy,omitempty"`
}

// ConfigMapRef mounts a lightweight SkillPack from a ConfigMap in the same namespace.
type ConfigMapRef struct {
	Name string `json:"name"`
}

// AgentProfile defines a Brain + Hands configuration profile for TARS tasks.
type AgentProfile struct {
	TypeMeta
	Metadata ObjectMeta       `json:"metadata"`
	Spec     AgentProfileSpec `json:"spec"`
}

// AgentProfileSpec specifies the Brain harness, policy, Hands sandbox, and orchestration settings.
type AgentProfileSpec struct {
	Description    string             `json:"description,omitempty"`
	Brain          BrainSpec          `json:"brain"`
	Policy         string             `json:"policy,omitempty"`
	PolicyFrom     *PolicyFromRef     `json:"policyFrom,omitempty"`
	Hands          HandsSpec          `json:"hands"`
	Orchestration  *OrchestrationSpec `json:"orchestration,omitempty"`
	OutputSchema   json.RawMessage    `json:"outputSchema,omitempty"`
	PromptTemplate string             `json:"promptTemplate,omitempty"`
	Sandbox        *SandboxSpec       `json:"sandbox,omitempty"`
	Limits         *LimitsSpec        `json:"limits,omitempty"`
}

// SandboxSpec names where the profile's session sandboxes come from.
type SandboxSpec struct {
	// WarmPool is the SandboxWarmPool, in the sandbox namespace, that the
	// profile's sessions claim from. The operator creates it and its
	// template.
	WarmPool string `json:"warmPool"`
	// LiveViews are the views the pool's sandboxes serve: "terminal_pty"
	// where Hands has a view port, "vnc" where it also has a desktop.
	LiveViews []string `json:"liveViews,omitempty"`
	// Hibernate says the pool's sandboxes keep the workspace and the
	// harness's sessions on volume claims, so a session can give up its
	// pod while idle and go on later.
	Hibernate bool `json:"hibernate,omitempty"`
}

// LimitsSpec bounds the lifecycle of the profile's sessions, in seconds.
// What is left out takes the orchestrator's default.
type LimitsSpec struct {
	DefaultRunTimeoutSeconds int64 `json:"defaultRunTimeoutSeconds,omitempty"`
	MaxRunTimeoutSeconds     int64 `json:"maxRunTimeoutSeconds,omitempty"`
	DefaultIdleTTLSeconds    int64 `json:"defaultIdleTtlSeconds,omitempty"`
	MaxIdleTTLSeconds        int64 `json:"maxIdleTtlSeconds,omitempty"`
	MaxLifetimeSeconds       int64 `json:"maxLifetimeSeconds,omitempty"`
}

// BrainSpec configures the Brain container image, harness, credentials, and skills.
type BrainSpec struct {
	Harness string         `json:"harness"`
	Image   string         `json:"image"`
	Auth    *BrainAuthSpec `json:"auth,omitempty"`
	Model   string         `json:"model,omitempty"`
	Effort  string         `json:"effort,omitempty"`
	Skills  []SkillRef     `json:"skills,omitempty"`
	// SessionMeta is sent to the harness as _meta of ACP session/new: the
	// harness's own options, such as which built-in tools are on. The
	// orchestrator passes it through without reading it.
	SessionMeta json.RawMessage `json:"sessionMeta,omitempty"`
}

// BrainAuthSpec binds model credentials to a Brain pod.
type BrainAuthSpec struct {
	SecretMount  *SecretMountAuth  `json:"secretMount,omitempty"`
	SecretEnvRef *SecretEnvRefAuth `json:"secretEnvRef,omitempty"`
}

// SecretMountAuth mounts a Secret containing OAuth seed files at /oauth-seed.
type SecretMountAuth struct {
	SecretName string `json:"secretName"`
}

// SecretEnvRefAuth injects API keys from a Secret via envFrom.
type SecretEnvRefAuth struct {
	SecretName string `json:"secretName"`
}

// SkillRef selects a skill path inside a referenced SkillPack.
type SkillRef struct {
	SkillPackRef string `json:"skillPackRef"`
	Path         string `json:"path"`
}

// PolicyFromRef loads POLICY.md from a referenced SkillPack path.
type PolicyFromRef struct {
	SkillPackRef string `json:"skillPackRef"`
	Path         string `json:"path"`
}

// HandsSpec configures the execution sandbox attached to a task.
type HandsSpec struct {
	Provider     string   `json:"provider"`
	Warmpool     string   `json:"warmpool,omitempty"`
	Namespace    string   `json:"namespace,omitempty"`
	WorkspaceDir string   `json:"workspaceDir,omitempty"`
	MCPPort      int      `json:"mcpPort,omitempty"`
	MCPPath      string   `json:"mcpPath,omitempty"`
	ReadOnly     bool     `json:"readOnly,omitempty"`
	AllowedTools []string `json:"allowedTools,omitempty"`
}

// OrchestrationSpec controls whether a profile can spawn child sessions.
type OrchestrationSpec struct {
	AllowSpawn           bool     `json:"allowSpawn,omitempty"`
	MaxChildren          int      `json:"maxChildren,omitempty"`
	AllowedChildProfiles []string `json:"allowedChildProfiles,omitempty"`
	// ResolveChildInterrupts lets the agent answer its children's
	// interrupts. Off unless set: API clients answer otherwise.
	ResolveChildInterrupts bool `json:"resolveChildInterrupts,omitempty"`
}
