package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/b0bby31/tars/pkg/contract"
)

func writeSkillFile(t *testing.T, dir, rel, content string) string {
	t.Helper()
	p := filepath.Join(dir, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestSeedHomeSelectiveOCISkillsRulesAndPolicyFrom(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "home")
	taskCfg := filepath.Join(root, "task-cfg")
	packsDir := filepath.Join(root, "skill-packs")

	// task-cfg omits POLICY.md/GEMINI.md so policyFrom is used.
	writeSkillFile(t, taskCfg, "mcp_config.json", `{"mcpServers":{"sandbox":{"serverUrl":"http://router/mcp"}}}`)
	writeSkillFile(t, taskCfg, "skills.json", `{
  "policyFrom": {"skillPack": "local-policies", "sourcePath": "policies/security-reviewer.md"},
  "skills": [
    {"skillPack": "core-workflows", "sourcePath": "skills/security-review"},
    {"skillPack": "core-workflows", "sourcePath": "rules/read-only.md"}
  ]
}`)

	// Populate OCI-style ImageVolume directory with an extra undeclared skill.
	writeSkillFile(t, filepath.Join(packsDir, "core-workflows"), "skills/security-review/SKILL.md", "---\nname: security-review\ndescription: review\n---\n# Security Review\n")
	writeSkillFile(t, filepath.Join(packsDir, "core-workflows"), "skills/security-review/references/checklist.md", "- check PSA\n")
	writeSkillFile(t, filepath.Join(packsDir, "core-workflows"), "skills/unrelated-skill/SKILL.md", "# Should NOT be copied\n")
	writeSkillFile(t, filepath.Join(packsDir, "core-workflows"), "rules/read-only.md", "# Always read-only\n")
	writeSkillFile(t, filepath.Join(packsDir, "core-workflows"), "rules/ignored-rule.md", "# Should NOT be copied\n")

	// ConfigMap-style flattened key (and Kubernetes ..data symlink simulation) for local-policies.
	polPack := filepath.Join(packsDir, "local-policies")
	dataDir := filepath.Join(polPack, "..2026_12_14")
	writeSkillFile(t, dataDir, "policies--security-reviewer.md", "# Policy From SkillPack\n")
	if err := os.Symlink("..2026_12_14", filepath.Join(polPack, "..data")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("..data", "policies--security-reviewer.md"), filepath.Join(polPack, "policies--security-reviewer.md")); err != nil {
		t.Fatal(err)
	}

	if err := seedHome(seedConfig{
		HomeDir:       home,
		TaskCfgDir:    taskCfg,
		SkillPacksDir: packsDir,
		SettingsFile:  writeSkillFile(t, root, "base.json", baseSettings),
	}); err != nil {
		t.Fatalf("seedHome failed: %v", err)
	}

	gotPolicy, err := os.ReadFile(filepath.Join(home, ".gemini", "GEMINI.md"))
	if err != nil || string(gotPolicy) != "# Policy From SkillPack\n" {
		t.Fatalf("GEMINI.md = %q, %v", gotPolicy, err)
	}
	if _, err := os.Stat(filepath.Join(home, ".gemini", "config", "skills", "security-review", "SKILL.md")); err != nil {
		t.Fatalf("declared skill missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(home, ".gemini", "config", "skills", "security-review", "references", "checklist.md")); err != nil {
		t.Fatalf("declared skill reference missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(home, ".gemini", "config", "rules", "read-only.md")); err != nil {
		t.Fatalf("declared rule missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(home, ".gemini", "config", "skills", "unrelated-skill")); !os.IsNotExist(err) {
		t.Fatalf("undeclared skill was copied into home! err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(home, ".gemini", "config", "rules", "ignored-rule.md")); !os.IsNotExist(err) {
		t.Fatalf("undeclared rule was copied into home! err=%v", err)
	}
}

func TestSeedHomeConfigMapFlattenedSkill(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "home")
	taskCfg := filepath.Join(root, "task-cfg")
	packsDir := filepath.Join(root, "skill-packs")

	writeSkillFile(t, taskCfg, "mcp_config.json", `{"mcpServers":{"sandbox":{"serverUrl":"http://router/mcp"}}}`)
	writeSkillFile(t, taskCfg, "POLICY.md", "# Inline Policy\n")
	writeSkillFile(t, taskCfg, "skills.json", `{"skills":[{"skillPack":"core-workflows","sourcePath":"skills/tdd-workflow"}]}`)
	writeSkillFile(t, filepath.Join(packsDir, "core-workflows"), "skills--tdd-workflow--SKILL.md", "# TDD Workflow\n")

	if err := seedHome(seedConfig{
		HomeDir:       home,
		TaskCfgDir:    taskCfg,
		SkillPacksDir: packsDir,
		SettingsFile:  writeSkillFile(t, root, "base.json", baseSettings),
	}); err != nil {
		t.Fatalf("seedHome failed: %v", err)
	}

	got, err := os.ReadFile(filepath.Join(home, ".gemini", "config", "skills", "tdd-workflow", "SKILL.md"))
	if err != nil || string(got) != "# TDD Workflow\n" {
		t.Fatalf("seeded SKILL.md = %q, %v", got, err)
	}
}

func TestSeedHomeSkillMDFilePaths(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "home")
	taskCfg := filepath.Join(root, "task-cfg")
	packsDir := filepath.Join(root, "skill-packs")

	writeSkillFile(t, taskCfg, "mcp_config.json", `{"mcpServers":{"sandbox":{"serverUrl":"http://router/mcp"}}}`)
	writeSkillFile(t, taskCfg, "POLICY.md", "# Inline Policy\n")
	writeSkillFile(t, taskCfg, "skills.json", `{
  "skills": [
    {"skillPack": "oci-pack", "sourcePath": "skills/alpha/SKILL.md"},
    {"skillPack": "cm-pack", "sourcePath": "skills/beta/SKILL.md"}
  ]
}`)
	writeSkillFile(t, filepath.Join(packsDir, "oci-pack"), "skills/alpha/SKILL.md", "# Alpha\n")
	writeSkillFile(t, filepath.Join(packsDir, "cm-pack"), "skills--beta--SKILL.md", "# Beta\n")

	if err := seedHome(seedConfig{
		HomeDir:       home,
		TaskCfgDir:    taskCfg,
		SkillPacksDir: packsDir,
		SettingsFile:  writeSkillFile(t, root, "base.json", baseSettings),
	}); err != nil {
		t.Fatalf("seedHome failed: %v", err)
	}

	if got, err := os.ReadFile(filepath.Join(home, ".gemini", "config", "skills", "alpha", "SKILL.md")); err != nil || string(got) != "# Alpha\n" {
		t.Fatalf("alpha SKILL.md = %q, %v", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(home, ".gemini", "config", "skills", "beta", "SKILL.md")); err != nil || string(got) != "# Beta\n" {
		t.Fatalf("beta SKILL.md = %q, %v", got, err)
	}
}

func TestSeedHomeRejectsSkillPackEscapeAndBadManifest(t *testing.T) {
	baseSetup := func(t *testing.T) (string, string, string, string) {
		t.Helper()
		root := t.TempDir()
		home := filepath.Join(root, "home")
		taskCfg := filepath.Join(root, "task-cfg")
		packsDir := filepath.Join(root, "skill-packs")
		writeSkillFile(t, taskCfg, "mcp_config.json", `{"mcpServers":{"sandbox":{"serverUrl":"http://router/mcp"}}}`)
		writeSkillFile(t, taskCfg, "POLICY.md", "# Policy\n")
		base := writeSkillFile(t, root, "base.json", baseSettings)
		return root, home, taskCfg, packsDir + "|" + base
	}

	t.Run("escaping symlink in skill dir", func(t *testing.T) {
		root, home, taskCfg, rest := baseSetup(t)
		parts := strings.Split(rest, "|")
		packsDir, base := parts[0], parts[1]
		secret := writeSkillFile(t, root, "host-secret.txt", "top-secret")
		skillDir := filepath.Join(packsDir, "core-workflows", "skills", "review")
		writeSkillFile(t, skillDir, "SKILL.md", "# Review\n")
		if err := os.Symlink(secret, filepath.Join(skillDir, "leak.txt")); err != nil {
			t.Fatal(err)
		}
		writeSkillFile(t, taskCfg, "skills.json", `{"skills":[{"skillPack":"core-workflows","sourcePath":"skills/review"}]}`)
		err := seedHome(seedConfig{HomeDir: home, TaskCfgDir: taskCfg, SkillPacksDir: packsDir, SettingsFile: base})
		if err == nil || !strings.Contains(err.Error(), "outside skill pack root") {
			t.Fatalf("expected symlink escape error, got %v", err)
		}
	})

	t.Run("directory symlink escaping declared skill within pack", func(t *testing.T) {
		_, home, taskCfg, rest := baseSetup(t)
		parts := strings.Split(rest, "|")
		packsDir, base := parts[0], parts[1]
		writeSkillFile(t, filepath.Join(packsDir, "core-workflows", "skills", "unrelated"), "SKILL.md", "# Secret\n")
		skillDir := filepath.Join(packsDir, "core-workflows", "skills", "review")
		writeSkillFile(t, skillDir, "SKILL.md", "# Review\n")
		if err := os.Symlink(filepath.Join("..", ".."), filepath.Join(skillDir, "all")); err != nil {
			t.Fatal(err)
		}
		writeSkillFile(t, taskCfg, "skills.json", `{"skills":[{"skillPack":"core-workflows","sourcePath":"skills/review"}]}`)
		err := seedHome(seedConfig{HomeDir: home, TaskCfgDir: taskCfg, SkillPacksDir: packsDir, SettingsFile: base})
		if err == nil || !strings.Contains(err.Error(), "outside declared skill directory") {
			t.Fatalf("expected declared skill escape error, got %v", err)
		}
	})

	t.Run("file symlink to undeclared sibling skill within pack", func(t *testing.T) {
		_, home, taskCfg, rest := baseSetup(t)
		parts := strings.Split(rest, "|")
		packsDir, base := parts[0], parts[1]
		writeSkillFile(t, filepath.Join(packsDir, "core-workflows", "skills", "unrelated"), "SKILL.md", "# Secret\n")
		skillDir := filepath.Join(packsDir, "core-workflows", "skills", "review")
		writeSkillFile(t, skillDir, "SKILL.md", "# Review\n")
		if err := os.Symlink(filepath.Join("..", "unrelated", "SKILL.md"), filepath.Join(skillDir, "leak.md")); err != nil {
			t.Fatal(err)
		}
		writeSkillFile(t, taskCfg, "skills.json", `{"skills":[{"skillPack":"core-workflows","sourcePath":"skills/review"}]}`)
		err := seedHome(seedConfig{HomeDir: home, TaskCfgDir: taskCfg, SkillPacksDir: packsDir, SettingsFile: base})
		if err == nil || !strings.Contains(err.Error(), "outside declared skill directory") {
			t.Fatalf("expected declared skill file leak error, got %v", err)
		}
	})

	t.Run("self-loop directory symlink inside declared skill", func(t *testing.T) {
		_, home, taskCfg, rest := baseSetup(t)
		parts := strings.Split(rest, "|")
		packsDir, base := parts[0], parts[1]
		skillDir := filepath.Join(packsDir, "core-workflows", "skills", "review")
		writeSkillFile(t, skillDir, "SKILL.md", "# Review\n")
		if err := os.Symlink(".", filepath.Join(skillDir, "loop")); err != nil {
			t.Fatal(err)
		}
		writeSkillFile(t, taskCfg, "skills.json", `{"skills":[{"skillPack":"core-workflows","sourcePath":"skills/review"}]}`)
		err := seedHome(seedConfig{HomeDir: home, TaskCfgDir: taskCfg, SkillPacksDir: packsDir, SettingsFile: base})
		if err == nil || !strings.Contains(err.Error(), "directory symlink") {
			t.Fatalf("expected directory symlink error, got %v", err)
		}
	})

	t.Run("non-SKILL.md regular file outside rules rejected", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			fileRel    string
			sourcePath string
		}{
			{"oci txt file", "notes.txt", "notes.txt"},
			{"configmap flattened file", "policies--notes.txt", "policies/notes.txt"},
			{"configmap security-reviewer.md", "policies--security-reviewer.md", "policies/security-reviewer.md"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, home, taskCfg, rest := baseSetup(t)
				parts := strings.Split(rest, "|")
				packsDir, base := parts[0], parts[1]
				writeSkillFile(t, filepath.Join(packsDir, "core-workflows"), tc.fileRel, "# Not a skill\n")
				writeSkillFile(t, taskCfg, "skills.json", `{"skills":[{"skillPack":"core-workflows","sourcePath":"`+tc.sourcePath+`"}]}`)
				err := seedHome(seedConfig{HomeDir: home, TaskCfgDir: taskCfg, SkillPacksDir: packsDir, SettingsFile: base})
				if err == nil {
					t.Fatalf("expected error for non-SKILL.md file %q", tc.sourcePath)
				}
			})
		}
	})

	t.Run("escaping symlink in policyFrom", func(t *testing.T) {
		root, home, taskCfg, rest := baseSetup(t)
		parts := strings.Split(rest, "|")
		packsDir, base := parts[0], parts[1]
		_ = os.Remove(filepath.Join(taskCfg, "POLICY.md"))
		secret := writeSkillFile(t, root, "host-secret.txt", "top-secret")
		polDir := filepath.Join(packsDir, "local-policies", "policies")
		if err := os.MkdirAll(polDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(secret, filepath.Join(polDir, "p.md")); err != nil {
			t.Fatal(err)
		}
		writeSkillFile(t, taskCfg, "skills.json", `{"policyFrom":{"skillPack":"local-policies","sourcePath":"policies/p.md"}}`)
		err := seedHome(seedConfig{HomeDir: home, TaskCfgDir: taskCfg, SkillPacksDir: packsDir, SettingsFile: base})
		if err == nil || !strings.Contains(err.Error(), "outside skill pack root") {
			t.Fatalf("expected policy symlink escape error, got %v", err)
		}
	})

	t.Run("skill dir missing SKILL.md", func(t *testing.T) {
		_, home, taskCfg, rest := baseSetup(t)
		parts := strings.Split(rest, "|")
		packsDir, base := parts[0], parts[1]
		writeSkillFile(t, filepath.Join(packsDir, "core-workflows", "skills", "empty-skill"), "notes.txt", "hi")
		writeSkillFile(t, taskCfg, "skills.json", `{"skills":[{"skillPack":"core-workflows","sourcePath":"skills/empty-skill"}]}`)
		err := seedHome(seedConfig{HomeDir: home, TaskCfgDir: taskCfg, SkillPacksDir: packsDir, SettingsFile: base})
		if err == nil || !strings.Contains(err.Error(), "SKILL.md") {
			t.Fatalf("expected missing SKILL.md error, got %v", err)
		}
	})

	t.Run("malformed skills.json", func(t *testing.T) {
		_, home, taskCfg, rest := baseSetup(t)
		parts := strings.Split(rest, "|")
		packsDir, base := parts[0], parts[1]
		writeSkillFile(t, taskCfg, "skills.json", `{"unknown": true}`)
		err := seedHome(seedConfig{HomeDir: home, TaskCfgDir: taskCfg, SkillPacksDir: packsDir, SettingsFile: base})
		if err == nil {
			t.Fatal("expected unknown field error")
		}
	})

	t.Run("skill packs byte limit exceeded", func(t *testing.T) {
		_, home, taskCfg, rest := baseSetup(t)
		parts := strings.Split(rest, "|")
		packsDir, base := parts[0], parts[1]
		big := writeSkillFile(t, filepath.Join(packsDir, "core-workflows", "skills", "huge"), "SKILL.md", "# Huge\n")
		if err := os.Truncate(big, maxSkillPackBytes+1); err != nil {
			t.Fatal(err)
		}
		writeSkillFile(t, taskCfg, "skills.json", `{"skills":[{"skillPack":"core-workflows","sourcePath":"skills/huge"}]}`)
		err := seedHome(seedConfig{HomeDir: home, TaskCfgDir: taskCfg, SkillPacksDir: packsDir, SettingsFile: base})
		if err == nil || !strings.Contains(err.Error(), "max size") {
			t.Fatalf("expected byte limit error, got %v", err)
		}
	})
}

func TestSeedHomeInjectsMCPTokenFromSecret(t *testing.T) {
	t.Run("injects bearer token into tars server", func(t *testing.T) {
		root := t.TempDir()
		home := filepath.Join(root, "home")
		taskCfg := filepath.Join(root, "task-cfg")
		taskSecret := filepath.Join(root, "task-secret")

		writeSkillFile(t, taskCfg, "mcp_config.json", `{"mcpServers":{"tars":{"serverUrl":"http://tars-orchestrator.agent-orchestrator.svc.cluster.local:8080/mcp"}}}`)
		writeSkillFile(t, taskCfg, "POLICY.md", "# Meta Policy\n")
		writeSkillFile(t, taskSecret, "token", "tars_pt1.parent01.deadbeef\n")

		if err := seedHome(seedConfig{
			HomeDir:       home,
			TaskCfgDir:    taskCfg,
			TaskSecretDir: taskSecret,
			SettingsFile:  writeSkillFile(t, root, "base.json", baseSettings),
		}); err != nil {
			t.Fatalf("seedHome failed: %v", err)
		}

		dst := filepath.Join(home, ".gemini", "config", "mcp_config.json")
		raw, err := os.ReadFile(dst)
		if err != nil {
			t.Fatalf("read seeded mcp_config.json: %v", err)
		}
		var cfg contract.MCPConfig
		if err := json.Unmarshal(raw, &cfg); err != nil {
			t.Fatalf("unmarshal seeded mcp_config.json: %v", err)
		}
		if got := cfg.MCPServers["tars"].Headers["Authorization"]; got != "Bearer tars_pt1.parent01.deadbeef" {
			t.Fatalf("Authorization = %q, want Bearer tars_pt1.parent01.deadbeef", got)
		}
		info, err := os.Stat(dst)
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("seeded mcp_config mode = %v, want 0600 (err=%v)", info.Mode().Perm(), err)
		}
	})

	t.Run("rejects empty token file", func(t *testing.T) {
		root := t.TempDir()
		home := filepath.Join(root, "home")
		taskCfg := filepath.Join(root, "task-cfg")
		taskSecret := filepath.Join(root, "task-secret")
		writeSkillFile(t, taskCfg, "mcp_config.json", `{"mcpServers":{"tars":{"serverUrl":"http://tars-orchestrator/mcp"}}}`)
		writeSkillFile(t, taskCfg, "POLICY.md", "# Policy\n")
		writeSkillFile(t, taskSecret, "token", "   \n")

		err := seedHome(seedConfig{
			HomeDir:       home,
			TaskCfgDir:    taskCfg,
			TaskSecretDir: taskSecret,
			SettingsFile:  writeSkillFile(t, root, "base.json", baseSettings),
		})
		if err == nil || !strings.Contains(err.Error(), "empty") {
			t.Fatalf("expected empty token error, got %v", err)
		}
	})

	t.Run("rejects missing tars server when token present", func(t *testing.T) {
		root := t.TempDir()
		home := filepath.Join(root, "home")
		taskCfg := filepath.Join(root, "task-cfg")
		taskSecret := filepath.Join(root, "task-secret")
		writeSkillFile(t, taskCfg, "mcp_config.json", `{"mcpServers":{"sandbox":{"serverUrl":"http://router/mcp"}}}`)
		writeSkillFile(t, taskCfg, "POLICY.md", "# Policy\n")
		writeSkillFile(t, taskSecret, "token", "tars_pt1.abc.def")

		err := seedHome(seedConfig{
			HomeDir:       home,
			TaskCfgDir:    taskCfg,
			TaskSecretDir: taskSecret,
			SettingsFile:  writeSkillFile(t, root, "base.json", baseSettings),
		})
		if err == nil || !strings.Contains(err.Error(), `missing "tars"`) {
			t.Fatalf("expected missing tars server error, got %v", err)
		}
	})
}
