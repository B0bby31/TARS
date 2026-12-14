// Package contract defines the harness-neutral Brain Contract types shared
// between tars-orchestrator and Brain runner containers.
package contract

import (
	"errors"
	"fmt"
	"path"
	"regexp"
	"strings"
)

var dns1123LabelRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

const (
	// TaskCfgDir is the read-only directory where per-task Brain config is mounted.
	TaskCfgDir = "/task-cfg"
	// CapabilitiesFile is the harness-neutral capability lockdown filename.
	CapabilitiesFile = "capabilities.json"
	// MCPConfigFile is the MCP server configuration filename.
	MCPConfigFile = "mcp_config.json"
	// PolicyFile is the resolved Markdown execution policy filename.
	PolicyFile = "POLICY.md"
	// SkillsFile is the mounted skills manifest filename.
	SkillsFile = "skills.json"
	// OutputSchemaFile is the optional JSON Schema filename for structured outputs.
	OutputSchemaFile = "output_schema.json"
	// SkillPacksDir is the read-only mount root for SkillPack volumes.
	SkillPacksDir = "/skill-packs"
	// TaskSecretDir is the read-only Secret mount containing ephemeral per-task MCP credentials.
	TaskSecretDir = "/task-secret"
	// MCPTokenFile is the filename holding the task-scoped Bearer token inside TaskSecretDir.
	MCPTokenFile = "token"
)

// Capabilities specifies harness-neutral tool restrictions for a Brain run.
type Capabilities struct {
	DisableLocalTools    bool     `json:"disableLocalTools"`
	DisableWebTools      bool     `json:"disableWebTools"`
	DisableSlashCommands bool     `json:"disableSlashCommands"`
	AllowedTools         []string `json:"allowedTools,omitempty"`
}

// Validate checks that Capabilities contains valid non-empty tool rules.
func (c Capabilities) Validate() error {
	for i, tool := range c.AllowedTools {
		if strings.TrimSpace(tool) == "" {
			return fmt.Errorf("allowedTools[%d] must not be empty", i)
		}
	}
	return nil
}

// MCPConfig configures the Streamable HTTP MCP servers available to a Brain run.
type MCPConfig struct {
	MCPServers map[string]MCPServer `json:"mcpServers"`
}

// MCPServer defines a single Streamable HTTP MCP server endpoint.
type MCPServer struct {
	ServerURL string            `json:"serverUrl"`
	Headers   map[string]string `json:"headers,omitempty"`
}

// Validate checks that MCPConfig defines a non-nil server map (which may be
// empty for hands-free pure-reasoning profiles) and valid server URLs.
func (m MCPConfig) Validate() error {
	if m.MCPServers == nil {
		return errors.New("mcpServers must not be nil")
	}
	for name, srv := range m.MCPServers {
		if strings.TrimSpace(name) == "" {
			return errors.New("mcpServers key must not be empty")
		}
		if strings.TrimSpace(srv.ServerURL) == "" {
			return fmt.Errorf("mcpServers[%q].serverUrl must not be empty", name)
		}
	}
	return nil
}

// SkillsManifest declares which skills, rules, and optional policy from
// /skill-packs should be activated for a Brain run.
type SkillsManifest struct {
	PolicyFrom *MountedPolicy `json:"policyFrom,omitempty"`
	Skills     []MountedSkill `json:"skills,omitempty"`
}

// MountedPolicy identifies a policy Markdown file inside a mounted SkillPack.
type MountedPolicy struct {
	SkillPack  string `json:"skillPack"`
	SourcePath string `json:"sourcePath"`
}

// MountedSkill identifies a single skill directory or rule file inside a mounted SkillPack.
type MountedSkill struct {
	SkillPack  string `json:"skillPack"`
	SourcePath string `json:"sourcePath"`
	Name       string `json:"name,omitempty"`
}

// IsRule reports whether this entry targets a rule file under rules/.
func (s MountedSkill) IsRule() bool {
	return strings.HasPrefix(s.SourcePath, "rules/")
}

// TargetName returns the destination skill/rule name under ~/.gemini/config/.
func (s MountedSkill) TargetName() string {
	if s.Name != "" {
		return s.Name
	}
	base := path.Base(s.SourcePath)
	if !s.IsRule() && base == "SKILL.md" {
		return path.Base(path.Dir(s.SourcePath))
	}
	return base
}

// Validate checks that the manifest's policyFrom and all skills/rules use safe,
// non-colliding pack names, relative paths, and target names.
func (m SkillsManifest) Validate() error {
	if m.PolicyFrom != nil {
		if err := m.PolicyFrom.Validate(); err != nil {
			return fmt.Errorf("policyFrom: %w", err)
		}
	}
	seenRules := make(map[string]bool)
	seenSkills := make(map[string]bool)
	for i, s := range m.Skills {
		if err := s.Validate(); err != nil {
			return fmt.Errorf("skills[%d]: %w", i, err)
		}
		target := s.TargetName()
		if s.IsRule() {
			if seenRules[target] {
				return fmt.Errorf("skills[%d]: duplicate rule target %q", i, target)
			}
			seenRules[target] = true
		} else {
			if seenSkills[target] {
				return fmt.Errorf("skills[%d]: duplicate skill target %q", i, target)
			}
			seenSkills[target] = true
		}
	}
	return nil
}

// Validate checks that MountedPolicy references a valid pack name and relative source path.
func (p MountedPolicy) Validate() error {
	if err := ValidateSkillPackName(p.SkillPack); err != nil {
		return err
	}
	return ValidateSourcePath(p.SourcePath)
}

// Validate checks that MountedSkill references a valid pack name, relative source path,
// and safe single-segment target name.
func (s MountedSkill) Validate() error {
	if err := ValidateSkillPackName(s.SkillPack); err != nil {
		return err
	}
	if err := ValidateSourcePath(s.SourcePath); err != nil {
		return err
	}
	if !s.IsRule() {
		base := path.Base(s.SourcePath)
		if strings.HasSuffix(strings.ToLower(base), ".md") && base != "SKILL.md" {
			return fmt.Errorf("sourcePath %q: skill paths must reference a directory or SKILL.md (use rules/ prefix for rule files)", s.SourcePath)
		}
	}
	if s.Name != "" {
		if err := validateTargetName(s.Name); err != nil {
			return fmt.Errorf("name: %w", err)
		}
	} else if err := validateTargetName(s.TargetName()); err != nil {
		return fmt.Errorf("derived target name: %w", err)
	}
	return nil
}

// ValidateSkillPackName verifies that name is a valid lowercase DNS-1123 label.
func ValidateSkillPackName(name string) error {
	if !dns1123LabelRE.MatchString(name) {
		return fmt.Errorf("skillPack %q must be a lowercase DNS-1123 label", name)
	}
	return nil
}

// ValidateSourcePath verifies that p is a clean relative POSIX path without traversal.
func ValidateSourcePath(p string) error {
	if p == "" {
		return errors.New("sourcePath must not be empty")
	}
	if strings.ContainsRune(p, '\\') || strings.ContainsRune(p, '\x00') {
		return fmt.Errorf("sourcePath %q contains invalid characters", p)
	}
	if strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") {
		return fmt.Errorf("sourcePath %q must not start or end with '/'", p)
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "" || seg == "." || seg == ".." || strings.TrimSpace(seg) != seg {
			return fmt.Errorf("sourcePath %q contains invalid segment %q", p, seg)
		}
	}
	return nil
}

func validateTargetName(name string) error {
	if name == "" || strings.TrimSpace(name) != name || name == "." || name == ".." {
		return fmt.Errorf("%q is not a valid target name", name)
	}
	if strings.ContainsAny(name, `/\`) || strings.ContainsRune(name, '\x00') {
		return fmt.Errorf("%q must be a single path segment", name)
	}
	return nil
}
