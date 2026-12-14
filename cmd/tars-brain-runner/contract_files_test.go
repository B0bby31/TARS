package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBuildAgySettingsRejectsNullAndTrailingCapabilities(t *testing.T) {
	dir := t.TempDir()
	base := writeTestFile(t, dir, "settings.json", baseSettings)
	for name, content := range map[string]string{
		"null":           `null`,
		"trailing token": `{"disableWebTools": true} {"allowedTools": ["mcp(*)"]}`,
	} {
		caps := writeTestFile(t, dir, "capabilities.json", content)
		if _, err := buildAgySettings(base, caps); err == nil {
			t.Errorf("%s: accepted %q", name, content)
		}
	}
}

func TestSeedHomePrefersContractPolicy(t *testing.T) {
	for name, tc := range map[string]struct {
		files map[string]string
		want  string
	}{
		"POLICY.md wins":           {map[string]string{"POLICY.md": "contract policy", "GEMINI.md": "legacy"}, "contract policy"},
		"GEMINI.md fallback":       {map[string]string{"GEMINI.md": "legacy only"}, "legacy only"},
		"POLICY.md alone suffices": {map[string]string{"POLICY.md": "contract only"}, "contract only"},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			taskCfg := filepath.Join(root, "task-cfg")
			if err := os.MkdirAll(taskCfg, 0o755); err != nil {
				t.Fatal(err)
			}
			writeTestFile(t, taskCfg, "mcp_config.json", `{"mcpServers":{"sandbox":{"serverUrl":"http://router/mcp"}}}`)
			for f, c := range tc.files {
				writeTestFile(t, taskCfg, f, c)
			}
			home := filepath.Join(root, "home")
			if err := seedHome(seedConfig{HomeDir: home, TaskCfgDir: taskCfg}); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(filepath.Join(home, ".gemini", "GEMINI.md"))
			if err != nil || strings.TrimSpace(string(got)) != tc.want {
				t.Fatalf("GEMINI.md = %q, %v", got, err)
			}
		})
	}
}
