package contract

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestContractJSONRoundTrip(t *testing.T) {
	caps := Capabilities{
		DisableLocalTools:    true,
		DisableWebTools:      true,
		DisableSlashCommands: true,
		AllowedTools:         []string{"mcp(sandbox/*)"},
	}
	if err := caps.Validate(); err != nil {
		t.Fatalf("Capabilities.Validate failed: %v", err)
	}

	rawCaps, err := json.Marshal(caps)
	if err != nil {
		t.Fatalf("marshal Capabilities: %v", err)
	}
	var gotCaps Capabilities
	if err := json.Unmarshal(rawCaps, &gotCaps); err != nil {
		t.Fatalf("unmarshal Capabilities: %v", err)
	}
	if !reflect.DeepEqual(gotCaps, caps) {
		t.Fatalf("Capabilities mismatch: got %+v, want %+v", gotCaps, caps)
	}

	mcpCfg := MCPConfig{
		MCPServers: map[string]MCPServer{
			"sandbox": {
				ServerURL: "http://sandbox-router.agent-sandbox-system.svc.cluster.local:8080/mcp",
				Headers: map[string]string{
					"X-Sandbox-ID":        "sandbox-123",
					"X-Sandbox-Namespace": "agent-sandboxes",
					"X-Sandbox-Port":      "8000",
				},
			},
		},
	}
	if err := mcpCfg.Validate(); err != nil {
		t.Fatalf("MCPConfig.Validate failed: %v", err)
	}

	rawMCP, err := json.Marshal(mcpCfg)
	if err != nil {
		t.Fatalf("marshal MCPConfig: %v", err)
	}
	var gotMCP MCPConfig
	if err := json.Unmarshal(rawMCP, &gotMCP); err != nil {
		t.Fatalf("unmarshal MCPConfig: %v", err)
	}
	if !reflect.DeepEqual(gotMCP, mcpCfg) {
		t.Fatalf("MCPConfig mismatch: got %+v, want %+v", gotMCP, mcpCfg)
	}

	skills := SkillsManifest{
		PolicyFrom: &MountedPolicy{
			SkillPack:  "local-policies",
			SourcePath: "policies/security-reviewer.md",
		},
		Skills: []MountedSkill{
			{
				SkillPack:  "core-workflows",
				SourcePath: "skills/verification-loop",
				Name:       "verification-loop",
			},
			{
				SkillPack:  "core-workflows",
				SourcePath: "skills/foo/SKILL.md",
			},
			{
				SkillPack:  "core-workflows",
				SourcePath: "skills/bar/SKILL.md",
			},
			{
				SkillPack:  "core-workflows",
				SourcePath: "SKILL.md",
				Name:       "custom",
			},
			{
				SkillPack:  "core-workflows",
				SourcePath: "rules/go-style.md",
			},
		},
	}
	if got := (MountedSkill{SkillPack: "core-workflows", SourcePath: "skills/foo/SKILL.md"}).TargetName(); got != "foo" {
		t.Fatalf("TargetName(skills/foo/SKILL.md) = %q, want foo", got)
	}
	if got := (MountedSkill{SkillPack: "core-workflows", SourcePath: "skills/bar/SKILL.md"}).TargetName(); got != "bar" {
		t.Fatalf("TargetName(skills/bar/SKILL.md) = %q, want bar", got)
	}
	if err := skills.Validate(); err != nil {
		t.Fatalf("SkillsManifest.Validate failed: %v", err)
	}
	rawSkills, err := json.Marshal(skills)
	if err != nil {
		t.Fatalf("marshal SkillsManifest: %v", err)
	}
	var gotSkills SkillsManifest
	if err := json.Unmarshal(rawSkills, &gotSkills); err != nil {
		t.Fatalf("unmarshal SkillsManifest: %v", err)
	}
	if !reflect.DeepEqual(gotSkills, skills) {
		t.Fatalf("SkillsManifest mismatch: got %+v, want %+v", gotSkills, skills)
	}
}

func TestContractValidationErrors(t *testing.T) {
	if err := (Capabilities{AllowedTools: []string{" "}}).Validate(); err == nil {
		t.Fatal("expected error for blank allowedTools entry")
	}

	if err := (MCPConfig{}).Validate(); err == nil {
		t.Fatal("expected error for nil mcpServers")
	}
	if err := (MCPConfig{MCPServers: map[string]MCPServer{}}).Validate(); err != nil {
		t.Fatalf("empty non-nil mcpServers should validate for hands-free profiles: %v", err)
	}

	if err := (MCPConfig{
		MCPServers: map[string]MCPServer{
			"sandbox": {ServerURL: ""},
		},
	}).Validate(); err == nil {
		t.Fatal("expected error for empty serverUrl")
	}

	for name, m := range map[string]SkillsManifest{
		"empty": {},
		"bad pack name": {
			Skills: []MountedSkill{{SkillPack: "Bad_Pack", SourcePath: "skills/a"}},
		},
		"leading slash": {
			Skills: []MountedSkill{{SkillPack: "core", SourcePath: "/skills/a"}},
		},
		"traversal": {
			Skills: []MountedSkill{{SkillPack: "core", SourcePath: "skills/../etc/passwd"}},
		},
		"backslash": {
			Skills: []MountedSkill{{SkillPack: `core`, SourcePath: `skills\a`}},
		},
		"bad explicit name": {
			Skills: []MountedSkill{{SkillPack: "core", SourcePath: "skills/a", Name: "../evil"}},
		},
		"duplicate skill target": {
			Skills: []MountedSkill{
				{SkillPack: "pack-a", SourcePath: "skills/review"},
				{SkillPack: "pack-b", SourcePath: "other/review"},
			},
		},
		"duplicate SKILL.md parent target": {
			Skills: []MountedSkill{
				{SkillPack: "pack-a", SourcePath: "skills/foo/SKILL.md"},
				{SkillPack: "pack-b", SourcePath: "other/foo/SKILL.md"},
			},
		},
		"bare SKILL.md without name": {
			Skills: []MountedSkill{
				{SkillPack: "pack-a", SourcePath: "SKILL.md"},
			},
		},
		"non-SKILL markdown outside rules": {
			Skills: []MountedSkill{
				{SkillPack: "pack-a", SourcePath: "policies/security-reviewer.md"},
			},
		},
		"nested rules markdown": {
			Skills: []MountedSkill{
				{SkillPack: "pack-a", SourcePath: "core/rules/x.md"},
			},
		},
		"lowercase skill.md": {
			Skills: []MountedSkill{
				{SkillPack: "pack-a", SourcePath: "skills/foo/skill.md"},
			},
		},
		"duplicate rule target": {
			Skills: []MountedSkill{
				{SkillPack: "pack-a", SourcePath: "rules/style.md"},
				{SkillPack: "pack-b", SourcePath: "rules/nested/style.md"},
			},
		},
		"bad policyFrom": {
			PolicyFrom: &MountedPolicy{SkillPack: "local-policies", SourcePath: "../secret"},
		},
	} {
		if name == "empty" {
			if err := m.Validate(); err != nil {
				t.Fatalf("empty SkillsManifest should validate cleanly: %v", err)
			}
			continue
		}
		if err := m.Validate(); err == nil {
			t.Errorf("%s: expected validation error", name)
		}
	}
}
