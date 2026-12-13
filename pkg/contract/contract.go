// Package contract defines the harness-neutral Brain Contract types shared
// between tars-orchestrator and Brain runner containers.
package contract

import (
	"errors"
	"fmt"
	"strings"
)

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

// Validate checks that MCPConfig defines at least one server with a non-empty URL.
func (m MCPConfig) Validate() error {
	if len(m.MCPServers) == 0 {
		return errors.New("mcpServers must contain at least one server")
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

// SkillsManifest declares which skills from /skill-packs should be activated.
type SkillsManifest struct {
	Skills []MountedSkill `json:"skills"`
}

// MountedSkill identifies a single skill directory inside a mounted SkillPack.
type MountedSkill struct {
	SkillPack  string `json:"skillPack"`
	SourcePath string `json:"sourcePath"`
	Name       string `json:"name,omitempty"`
}
