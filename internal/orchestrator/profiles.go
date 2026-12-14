package orchestrator

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/google/jsonschema-go/jsonschema"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
	"github.com/b0bby31/tars/pkg/contract"
)

// DefaultProfileName is used when a task does not name a profile. Unless an
// AgentProfile CR with this name exists, it resolves to a built-in profile
// derived from the orchestrator's environment configuration.
const DefaultProfileName = "default"

const (
	harnessAgy           = "agy"
	providerAgentSandbox = "agent-sandbox"

	profileSourceCRD     = "crd"
	profileSourceBuiltin = "builtin"
)

var (
	// ErrProfileNotFound means no AgentProfile with the requested name exists.
	ErrProfileNotFound = errors.New("profile not found")
	// ErrProfileNotRunnable means the profile exists but uses features this
	// orchestrator cannot run yet, or is invalid.
	ErrProfileNotRunnable = errors.New("profile is not runnable")
	// ErrProfilesNotSynced means the AgentProfile cache has not synced yet.
	ErrProfilesNotSynced = errors.New("agent profiles are not synced yet")
)

// readOnlyHandsTools is the Brain allowlist for read-only profiles that do not
// declare allowedTools. It mirrors the tools a read-only tars-hands exposes.
var readOnlyHandsTools = []string{
	"mcp(sandbox/read_file)",
	"mcp(sandbox/list_files)",
	"mcp(sandbox/search_files)",
}

// ProfileSource provides AgentProfile and SkillPack custom resources.
type ProfileSource interface {
	GetProfile(name string) (*v1alpha1.AgentProfile, bool)
	ListProfiles() []*v1alpha1.AgentProfile
	GetSkillPack(name string) (*v1alpha1.SkillPack, bool)
	HasSynced() bool
}

// StaticProfileSource is an in-memory ProfileSource, for tests and for running
// without the CRDs.
type StaticProfileSource struct {
	Profiles   map[string]*v1alpha1.AgentProfile
	SkillPacks map[string]*v1alpha1.SkillPack
}

// GetProfile implements ProfileSource.
func (s *StaticProfileSource) GetProfile(name string) (*v1alpha1.AgentProfile, bool) {
	p, ok := s.Profiles[name]
	return p, ok
}

// ListProfiles implements ProfileSource.
func (s *StaticProfileSource) ListProfiles() []*v1alpha1.AgentProfile {
	out := make([]*v1alpha1.AgentProfile, 0, len(s.Profiles))
	for _, p := range s.Profiles {
		out = append(out, p)
	}
	return out
}

// GetSkillPack implements ProfileSource.
func (s *StaticProfileSource) GetSkillPack(name string) (*v1alpha1.SkillPack, bool) {
	p, ok := s.SkillPacks[name]
	return p, ok
}

// HasSynced implements ProfileSource.
func (s *StaticProfileSource) HasSynced() bool { return true }

// ProfileInfo is the GET /v1/profiles representation of a profile.
type ProfileInfo struct {
	Name         string           `json:"name"`
	Description  string           `json:"description,omitempty"`
	Source       string           `json:"source"`
	Harness      string           `json:"harness"`
	Image        string           `json:"image"`
	Hands        ProfileHandsInfo `json:"hands"`
	OutputSchema json.RawMessage  `json:"output_schema,omitempty"`
	Runnable     bool             `json:"runnable"`
	Problems     []string         `json:"problems,omitempty"`
	Warnings     []string         `json:"warnings,omitempty"`
}

// ProfileHandsInfo summarizes a profile's Hands configuration.
type ProfileHandsInfo struct {
	Provider     string   `json:"provider"`
	Warmpool     string   `json:"warmpool,omitempty"`
	Namespace    string   `json:"namespace,omitempty"`
	ReadOnly     bool     `json:"read_only"`
	AllowedTools []string `json:"allowed_tools"`
}

// builtinDefaultProfile reproduces the Milestone 1 behavior from env config.
func (e *Engine) builtinDefaultProfile() *v1alpha1.AgentProfile {
	return &v1alpha1.AgentProfile{
		TypeMeta: v1alpha1.TypeMeta{APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindAgentProfile},
		Metadata: v1alpha1.ObjectMeta{Name: DefaultProfileName, Namespace: e.cfg.OrchestratorNamespace},
		Spec: v1alpha1.AgentProfileSpec{
			Description: "Built-in default profile from tars-orchestrator configuration.",
			Brain: v1alpha1.BrainSpec{
				Harness: harnessAgy,
				Image:   e.cfg.BrainImage,
				Model:   e.cfg.BrainModel,
				Effort:  e.cfg.BrainEffort,
				Auth: &v1alpha1.BrainAuthSpec{
					SecretMount: &v1alpha1.SecretMountAuth{SecretName: e.cfg.OAuthSecretName},
				},
			},
			Hands: v1alpha1.HandsSpec{
				Provider:     providerAgentSandbox,
				Warmpool:     e.cfg.SandboxWarmpool,
				Namespace:    e.cfg.SandboxNamespace,
				WorkspaceDir: e.cfg.SandboxWorkspaceDir,
				MCPPort:      e.cfg.SandboxMCPPort,
				MCPPath:      e.cfg.SandboxMCPPath,
			},
		},
	}
}

// lookupProfile returns the AgentProfile CR named name, or the built-in
// default profile for DefaultProfileName.
func (e *Engine) lookupProfile(name string) (*v1alpha1.AgentProfile, string, error) {
	if e.profiles != nil {
		if p, ok := e.profiles.GetProfile(name); ok {
			return p, profileSourceCRD, nil
		}
	}
	if name == DefaultProfileName {
		return e.builtinDefaultProfile(), profileSourceBuiltin, nil
	}
	return nil, "", fmt.Errorf("%w: %q", ErrProfileNotFound, name)
}

// resolveProfileForSubmit looks up and validates a profile for a new task and
// returns the spec snapshot stored with the task.
func (e *Engine) resolveProfileForSubmit(name string) (string, json.RawMessage, error) {
	if name == "" {
		name = DefaultProfileName
	}
	if e.profiles != nil && !e.profiles.HasSynced() {
		return "", nil, ErrProfilesNotSynced
	}
	p, _, err := e.lookupProfile(name)
	if err != nil {
		return "", nil, err
	}
	if problems := e.profileProblems(p); len(problems) > 0 {
		return "", nil, fmt.Errorf("%w: %q: %s", ErrProfileNotRunnable, name, strings.Join(problems, "; "))
	}
	snapshot, err := json.Marshal(p.Spec)
	if err != nil {
		return "", nil, fmt.Errorf("snapshot profile %q: %w", name, err)
	}
	return name, snapshot, nil
}

// taskProfile returns the profile a task runs with: its submit-time snapshot,
// or (for tasks created before snapshots existed) the current profile.
func (e *Engine) taskProfile(task *store.Task) (*v1alpha1.AgentProfileSpec, error) {
	if len(task.ProfileSpec) > 0 {
		var spec v1alpha1.AgentProfileSpec
		if err := json.Unmarshal(task.ProfileSpec, &spec); err != nil {
			return nil, fmt.Errorf("decode profile snapshot: %w", err)
		}
		return &spec, nil
	}
	name := task.Profile
	if name == "" {
		name = DefaultProfileName
	}
	p, _, err := e.lookupProfile(name)
	if err != nil {
		return nil, err
	}
	return &p.Spec, nil
}

// profileProblems lists the reasons a profile cannot run on this orchestrator.
func (e *Engine) profileProblems(p *v1alpha1.AgentProfile) []string {
	var problems []string
	spec := p.Spec

	if h := spec.Brain.Harness; h != "" && h != harnessAgy {
		problems = append(problems, fmt.Sprintf("brain.harness %q is not supported (only %q)", h, harnessAgy))
	}
	if strings.TrimSpace(spec.Brain.Image) == "" {
		problems = append(problems, "brain.image must be set")
	}
	if auth := spec.Brain.Auth; auth != nil {
		if auth.SecretMount != nil && strings.TrimSpace(auth.SecretMount.SecretName) == "" {
			problems = append(problems, "brain.auth.secretMount.secretName must be set")
		}
		if auth.SecretEnvRef != nil && strings.TrimSpace(auth.SecretEnvRef.SecretName) == "" {
			problems = append(problems, "brain.auth.secretEnvRef.secretName must be set")
		}
	}
	switch spec.Hands.Provider {
	case providerAgentSandbox:
		if strings.TrimSpace(spec.Hands.Warmpool) == "" {
			problems = append(problems, "hands.warmpool must be set for provider agent-sandbox")
		}
	case "none":
		problems = append(problems, `hands.provider "none" is not supported until Milestone 4 (meta-orchestrator)`)
	default:
		problems = append(problems, fmt.Sprintf("hands.provider %q is not supported (only %q)", spec.Hands.Provider, providerAgentSandbox))
	}
	if spec.Orchestration != nil && spec.Orchestration.AllowSpawn {
		problems = append(problems, "orchestration.allowSpawn is not supported until Milestone 4 (/mcp)")
	}
	if spec.PolicyFrom != nil && strings.TrimSpace(spec.Policy) == "" {
		problems = append(problems, "policyFrom is not supported until Milestone 3 (SkillPack mounts); set spec.policy")
	}
	if t := spec.PromptTemplate; t != "" && !strings.Contains(t, "{{prompt}}") {
		problems = append(problems, "promptTemplate must contain {{prompt}}")
	}
	if err := capabilitiesFor(&spec).Validate(); err != nil {
		problems = append(problems, "hands.allowedTools: "+err.Error())
	}
	if len(spec.OutputSchema) > 0 {
		if _, err := compileOutputSchema(spec.OutputSchema); err != nil {
			problems = append(problems, "outputSchema: "+err.Error())
		}
	}
	return problems
}

// profileWarnings lists non-fatal issues worth surfacing in GET /v1/profiles.
func (e *Engine) profileWarnings(p *v1alpha1.AgentProfile) []string {
	var warnings []string
	if len(p.Spec.Brain.Skills) > 0 {
		warnings = append(warnings, "brain.skills are not mounted until Milestone 3 (SkillPack mounts)")
	}
	refs := map[string]bool{}
	for _, s := range p.Spec.Brain.Skills {
		refs[s.SkillPackRef] = true
	}
	if p.Spec.PolicyFrom != nil {
		refs[p.Spec.PolicyFrom.SkillPackRef] = true
	}
	var missing []string
	for ref := range refs {
		if ref == "" {
			continue
		}
		if e.profiles == nil {
			missing = append(missing, ref)
			continue
		}
		if _, ok := e.profiles.GetSkillPack(ref); !ok {
			missing = append(missing, ref)
		}
	}
	sort.Strings(missing)
	for _, ref := range missing {
		warnings = append(warnings, fmt.Sprintf("SkillPack %q not found", ref))
	}
	if p.Spec.PolicyFrom != nil && strings.TrimSpace(p.Spec.Policy) != "" {
		warnings = append(warnings, "both policy and policyFrom are set; policyFrom is ignored")
	}
	if p.Spec.Hands.ReadOnly && slices.ContainsFunc(p.Spec.Hands.AllowedTools, allowsSandboxWrites) {
		warnings = append(warnings, "hands.readOnly is true but allowedTools permit sandbox writes; Hands will reject them")
	}
	return warnings
}

func allowsSandboxWrites(rule string) bool {
	switch rule {
	case "mcp(sandbox/*)", "mcp(sandbox/write_file)", "mcp(sandbox/edit_file)", "mcp(sandbox/run_command)":
		return true
	}
	return false
}

// ListProfiles returns every known profile with its runnability, sorted by name.
func (e *Engine) ListProfiles() []ProfileInfo {
	var profiles []*v1alpha1.AgentProfile
	sources := map[string]string{}
	if e.profiles != nil {
		for _, p := range e.profiles.ListProfiles() {
			profiles = append(profiles, p)
			sources[p.Metadata.Name] = profileSourceCRD
		}
	}
	if _, ok := sources[DefaultProfileName]; !ok {
		profiles = append(profiles, e.builtinDefaultProfile())
		sources[DefaultProfileName] = profileSourceBuiltin
	}

	out := make([]ProfileInfo, 0, len(profiles))
	for _, p := range profiles {
		problems := e.profileProblems(p)
		out = append(out, ProfileInfo{
			Name:        p.Metadata.Name,
			Description: p.Spec.Description,
			Source:      sources[p.Metadata.Name],
			Harness:     orDefault(p.Spec.Brain.Harness, harnessAgy),
			Image:       p.Spec.Brain.Image,
			Hands: ProfileHandsInfo{
				Provider:     p.Spec.Hands.Provider,
				Warmpool:     p.Spec.Hands.Warmpool,
				Namespace:    orDefault(p.Spec.Hands.Namespace, e.cfg.SandboxNamespace),
				ReadOnly:     p.Spec.Hands.ReadOnly,
				AllowedTools: capabilitiesFor(&p.Spec).AllowedTools,
			},
			OutputSchema: p.Spec.OutputSchema,
			Runnable:     len(problems) == 0,
			Problems:     problems,
			Warnings:     e.profileWarnings(p),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// ProfilesSynced reports whether the AgentProfile cache is ready (always true
// without a ProfileSource).
func (e *Engine) ProfilesSynced() bool {
	return e.profiles == nil || e.profiles.HasSynced()
}

// capabilitiesFor derives the harness-neutral capabilities.json for a profile.
// Local and web tools are always disabled: the Brain acts only through MCP.
func capabilitiesFor(spec *v1alpha1.AgentProfileSpec) contract.Capabilities {
	allowed := slices.Clone(spec.Hands.AllowedTools)
	if len(allowed) == 0 {
		if spec.Hands.ReadOnly {
			allowed = slices.Clone(readOnlyHandsTools)
		} else {
			allowed = []string{"mcp(sandbox/*)"}
		}
	}
	return contract.Capabilities{
		DisableLocalTools:    true,
		DisableWebTools:      true,
		DisableSlashCommands: true,
		AllowedTools:         allowed,
	}
}

// renderPrompt renders a profile's promptTemplate. An empty template keeps the
// Milestone 1 instruction. Placeholders are substituted in a single pass, so a
// user prompt containing "{{task_id}}" is not expanded.
func renderPrompt(template, prompt, branchPrefix, taskID, workspaceDir string) string {
	if strings.TrimSpace(workspaceDir) == "" {
		workspaceDir = "/workspace/repo"
	}
	if template == "" {
		return BuildTaskInstruction(prompt, branchPrefix, taskID, workspaceDir)
	}
	return strings.NewReplacer(
		"{{prompt}}", prompt,
		"{{task_id}}", taskID,
		"{{branch_prefix}}", branchPrefix,
		"{{branch_name}}", branchPrefix+"/"+taskID,
		"{{workspace_dir}}", workspaceDir,
	).Replace(template)
}

// compileOutputSchema parses and resolves a profile's outputSchema.
func compileOutputSchema(raw json.RawMessage) (*jsonschema.Resolved, error) {
	var schema jsonschema.Schema
	if err := contract.DecodeObject(raw, &schema, false); err != nil {
		return nil, fmt.Errorf("parse: %w", err)
	}
	resolved, err := schema.Resolve(nil)
	if err != nil {
		return nil, fmt.Errorf("resolve: %w", err)
	}
	return resolved, nil
}

// validateResult checks a Brain result object against a profile's outputSchema.
func validateResult(schemaRaw, result json.RawMessage) error {
	resolved, err := compileOutputSchema(schemaRaw)
	if err != nil {
		return fmt.Errorf("invalid outputSchema: %w", err)
	}
	var instance any
	if err := json.Unmarshal(result, &instance); err != nil {
		return fmt.Errorf("result is not JSON: %w", err)
	}
	return resolved.Validate(instance)
}

func orDefault(v, fallback string) string {
	if strings.TrimSpace(v) == "" {
		return fallback
	}
	return v
}
