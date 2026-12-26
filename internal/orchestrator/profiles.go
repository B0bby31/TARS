package orchestrator

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/google/jsonschema-go/jsonschema"

	store "github.com/b0bby31/tars/internal/taskstore"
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
	providerNone         = "none"
	defaultMaxChildren   = 5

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
	// ErrChildProfileNotAllowed means a parent profile cannot spawn the requested child profile.
	ErrChildProfileNotAllowed = errors.New("child profile is not allowed by parent profile")
	// ErrMaxChildrenExceeded means a parent task already reached maxChildren.
	ErrMaxChildrenExceeded = errors.New("parent task reached maxChildren limit")
	// ErrMaxDepthExceeded means a task exceeded the maximum orchestration recursion depth (1).
	ErrMaxDepthExceeded = errors.New("task depth limit exceeded (max depth is 1)")
	// ErrParentNotActive means a parent task is already terminal and cannot spawn children.
	ErrParentNotActive = errors.New("parent task is no longer active")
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
	Name          string                      `json:"name"`
	Description   string                      `json:"description,omitempty"`
	Source        string                      `json:"source"`
	Harness       string                      `json:"harness"`
	Image         string                      `json:"image"`
	Skills        []v1alpha1.SkillRef         `json:"skills,omitempty"`
	PolicyFrom    *v1alpha1.PolicyFromRef     `json:"policy_from,omitempty"`
	Hands         ProfileHandsInfo            `json:"hands"`
	Orchestration *v1alpha1.OrchestrationSpec `json:"orchestration,omitempty"`
	OutputSchema  json.RawMessage             `json:"output_schema,omitempty"`
	Runnable      bool                        `json:"runnable"`
	Problems      []string                    `json:"problems,omitempty"`
	Warnings      []string                    `json:"warnings,omitempty"`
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

// resolveProfileForSubmit looks up and validates a profile (and any referenced
// SkillPacks) for a new task, returning the profile and skill-pack snapshots
// stored on the task.
func (e *Engine) resolveProfileForSubmit(name string) (string, json.RawMessage, json.RawMessage, error) {
	if name == "" {
		name = DefaultProfileName
	}
	if e.profiles != nil && !e.profiles.HasSynced() {
		return "", nil, nil, ErrProfilesNotSynced
	}
	p, _, err := e.lookupProfile(name)
	if err != nil {
		return "", nil, nil, err
	}
	if problems := e.profileProblems(p); len(problems) > 0 {
		return "", nil, nil, fmt.Errorf("%w: %q: %s", ErrProfileNotRunnable, name, strings.Join(problems, "; "))
	}
	snapshot, err := json.Marshal(p.Spec)
	if err != nil {
		return "", nil, nil, fmt.Errorf("snapshot profile %q: %w", name, err)
	}
	var packsSnapshot json.RawMessage
	if refs := referencedSkillPacks(&p.Spec); len(refs) > 0 {
		mounts := make([]SkillPackMount, 0, len(refs))
		for _, ref := range refs {
			sp, ok := e.profiles.GetSkillPack(ref)
			if !ok {
				return "", nil, nil, fmt.Errorf("%w: %q: SkillPack %q not found", ErrProfileNotRunnable, name, ref)
			}
			mounts = append(mounts, SkillPackMount{Name: sp.Metadata.Name, Source: sp.Spec.Source})
		}
		packsSnapshot, err = json.Marshal(mounts)
		if err != nil {
			return "", nil, nil, fmt.Errorf("snapshot skill packs for %q: %w", name, err)
		}
	}
	return name, snapshot, packsSnapshot, nil
}

// taskSkillPacksAndManifest returns the SkillPack mounts and skills.json
// manifest resolved for a task.
//
// Tasks queued under Milestone 2 carry a ProfileSpec snapshot (potentially
// listing brain.skills that Milestone 2 ignored) without a SkillPacks
// snapshot; preserve Milestone 2 behaviour by returning nil/nil for those
// instead of failing live SkillPack lookups. Legacy Milestone 1 tasks with
// neither snapshot fall back to live lookup.
func (e *Engine) taskSkillPacksAndManifest(task *store.Task, spec *v1alpha1.AgentProfileSpec) ([]SkillPackMount, *contract.SkillsManifest, error) {
	if len(task.SkillPacks) > 0 {
		var mounts []SkillPackMount
		if err := json.Unmarshal(task.SkillPacks, &mounts); err != nil {
			return nil, nil, fmt.Errorf("decode skill_packs snapshot: %w", err)
		}
		return mounts, skillsManifestFor(spec), nil
	}
	if len(task.ProfileSpec) > 0 {
		return nil, nil, nil
	}
	manifest := skillsManifestFor(spec)
	refs := referencedSkillPacks(spec)
	if len(refs) == 0 {
		return nil, manifest, nil
	}
	if e.profiles == nil {
		return nil, nil, fmt.Errorf("resolve skill packs %v: no ProfileSource configured", refs)
	}
	mounts := make([]SkillPackMount, 0, len(refs))
	for _, ref := range refs {
		sp, ok := e.profiles.GetSkillPack(ref)
		if !ok {
			return nil, nil, fmt.Errorf("SkillPack %q not found", ref)
		}
		mounts = append(mounts, SkillPackMount{Name: sp.Metadata.Name, Source: sp.Spec.Source})
	}
	return mounts, manifest, nil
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
	case providerNone:
	default:
		problems = append(problems, fmt.Sprintf("hands.provider %q is not supported (only %q or %q)", spec.Hands.Provider, providerAgentSandbox, providerNone))
	}
	if spec.Orchestration != nil && spec.Orchestration.AllowSpawn {
		if spec.Hands.Provider != providerNone {
			problems = append(problems, `orchestration.allowSpawn requires hands.provider "none"`)
		}
		if spec.Orchestration.MaxChildren < 0 {
			problems = append(problems, "orchestration.maxChildren must be >= 0")
		}
		if len(spec.Orchestration.AllowedChildProfiles) == 0 {
			problems = append(problems, "orchestration.allowedChildProfiles must list at least one child profile when allowSpawn is true")
		}
		for _, child := range spec.Orchestration.AllowedChildProfiles {
			if child == "" || child != strings.TrimSpace(child) || len(child) > 253 || !profileNameRE.MatchString(child) {
				problems = append(problems, fmt.Sprintf("orchestration.allowedChildProfiles entry %q must be a valid Kubernetes object name without whitespace", child))
				continue
			}
			if child == p.Metadata.Name {
				problems = append(problems, "orchestration.allowedChildProfiles must not include self")
				continue
			}
			if e.profiles != nil {
				if cp, ok := e.profiles.GetProfile(child); ok && cp.Spec.Orchestration != nil && cp.Spec.Orchestration.AllowSpawn {
					problems = append(problems, fmt.Sprintf("allowed child profile %q cannot enable allowSpawn (max depth is 1)", child))
				}
			}
		}
	}
	if manifest := skillsManifestFor(&spec); manifest != nil {
		if err := manifest.Validate(); err != nil {
			problems = append(problems, "skills/policyFrom: "+err.Error())
		}
	}
	for _, ref := range referencedSkillPacks(&spec) {
		if e.profiles == nil {
			problems = append(problems, fmt.Sprintf("SkillPack %q cannot be resolved without a ProfileSource", ref))
			continue
		}
		sp, ok := e.profiles.GetSkillPack(ref)
		if !ok {
			problems = append(problems, fmt.Sprintf("SkillPack %q not found", ref))
			continue
		}
		for _, prob := range SkillPackProblems(sp) {
			problems = append(problems, fmt.Sprintf("SkillPack %q: %s", ref, prob))
		}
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

// SkillPackProblems lists the reasons a SkillPack CR is invalid.
func SkillPackProblems(sp *v1alpha1.SkillPack) []string {
	var problems []string
	if sp == nil {
		return []string{"skill pack is nil"}
	}
	if err := contract.ValidateSkillPackName(sp.Metadata.Name); err != nil {
		problems = append(problems, err.Error())
	}
	hasOCI := sp.Spec.Source.OCI != nil
	hasCM := sp.Spec.Source.ConfigMapRef != nil
	switch {
	case !hasOCI && !hasCM:
		problems = append(problems, "source must configure oci or configMapRef")
	case hasOCI && hasCM:
		problems = append(problems, "source must set only one of oci or configMapRef")
	case hasOCI:
		if strings.TrimSpace(sp.Spec.Source.OCI.Reference) == "" {
			problems = append(problems, "source.oci.reference must be set")
		}
		switch sp.Spec.Source.OCI.PullPolicy {
		case "", "Always", "IfNotPresent", "Never":
		default:
			problems = append(problems, fmt.Sprintf("source.oci.pullPolicy %q is invalid", sp.Spec.Source.OCI.PullPolicy))
		}
	case hasCM:
		if strings.TrimSpace(sp.Spec.Source.ConfigMapRef.Name) == "" {
			problems = append(problems, "source.configMapRef.name must be set")
		}
	}
	return problems
}

// profileWarnings lists non-fatal issues worth surfacing in GET /v1/profiles.
func (e *Engine) profileWarnings(p *v1alpha1.AgentProfile) []string {
	var warnings []string
	hasPolicyFrom := p.Spec.PolicyFrom != nil
	hasInlinePolicy := strings.TrimSpace(p.Spec.Policy) != ""
	if hasPolicyFrom && hasInlinePolicy {
		warnings = append(warnings, "both policy and policyFrom are set; policyFrom is ignored")
	}
	if hasPolicyFrom && !hasInlinePolicy {
		profileImage := strings.TrimSpace(p.Spec.Brain.Image)
		defaultImage := strings.TrimSpace(e.cfg.BrainImage)
		if profileImage != "" && defaultImage != "" && profileImage != defaultImage {
			warnings = append(warnings, "policyFrom requires a Milestone 3+ agy-brain image; profile brain.image differs from orchestrator BRAIN_IMAGE")
		}
	}
	if p.Spec.Hands.ReadOnly && slices.ContainsFunc(p.Spec.Hands.AllowedTools, allowsSandboxWrites) {
		warnings = append(warnings, "hands.readOnly is true but allowedTools permit sandbox writes; Hands will reject them")
	}
	if p.Spec.Orchestration != nil && p.Spec.Orchestration.AllowSpawn && e.profiles != nil {
		for _, child := range p.Spec.Orchestration.AllowedChildProfiles {
			if child == "" || child != strings.TrimSpace(child) || child == DefaultProfileName {
				continue
			}
			if _, ok := e.profiles.GetProfile(child); !ok {
				warnings = append(warnings, fmt.Sprintf("allowed child profile %q not found", child))
			}
		}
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
			Skills:      slices.Clone(p.Spec.Brain.Skills),
			PolicyFrom:  p.Spec.PolicyFrom,
			Hands: ProfileHandsInfo{
				Provider:     p.Spec.Hands.Provider,
				Warmpool:     p.Spec.Hands.Warmpool,
				Namespace:    orDefault(p.Spec.Hands.Namespace, e.cfg.SandboxNamespace),
				ReadOnly:     p.Spec.Hands.ReadOnly,
				AllowedTools: capabilitiesFor(&p.Spec).AllowedTools,
			},
			Orchestration: p.Spec.Orchestration,
			OutputSchema:  p.Spec.OutputSchema,
			Runnable:      len(problems) == 0,
			Problems:      problems,
			Warnings:      e.profileWarnings(p),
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
		switch {
		case spec.Orchestration != nil && spec.Orchestration.AllowSpawn:
			allowed = []string{"mcp(tars/*)"}
		case spec.Hands.Provider == providerNone:
			allowed = nil
		case spec.Hands.ReadOnly:
			allowed = slices.Clone(readOnlyHandsTools)
		default:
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

func skillsManifestFor(spec *v1alpha1.AgentProfileSpec) *contract.SkillsManifest {
	hasPolicyFrom := spec.PolicyFrom != nil && strings.TrimSpace(spec.Policy) == ""
	if !hasPolicyFrom && len(spec.Brain.Skills) == 0 {
		return nil
	}
	m := &contract.SkillsManifest{}
	if hasPolicyFrom {
		m.PolicyFrom = &contract.MountedPolicy{
			SkillPack:  spec.PolicyFrom.SkillPackRef,
			SourcePath: spec.PolicyFrom.Path,
		}
	}
	for _, s := range spec.Brain.Skills {
		m.Skills = append(m.Skills, contract.MountedSkill{
			SkillPack:  s.SkillPackRef,
			SourcePath: s.Path,
		})
	}
	return m
}

func referencedSkillPacks(spec *v1alpha1.AgentProfileSpec) []string {
	seen := map[string]bool{}
	for _, s := range spec.Brain.Skills {
		if s.SkillPackRef != "" {
			seen[s.SkillPackRef] = true
		}
	}
	if spec.PolicyFrom != nil && strings.TrimSpace(spec.Policy) == "" && spec.PolicyFrom.SkillPackRef != "" {
		seen[spec.PolicyFrom.SkillPackRef] = true
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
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
