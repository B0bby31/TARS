package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

const baseSettings = `{
  "$schema": "https://example.invalid/agy-settings.json",
  "toolPermission": "request-review",
  "disableSlashCommands": false,
  "permissions": {
    "allow": ["mcp(sandbox/*)"],
    "deny": ["command(*)", "custom(*)"]
  }
}`

func writeTestFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func assertJSONFileEqual(t *testing.T, path, want string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var got, exp any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("%s is not JSON: %v", path, err)
	}
	if err := json.Unmarshal([]byte(want), &exp); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, exp) {
		t.Fatalf("%s = %s, want %s", path, raw, want)
	}
}

func TestBuildAgySettingsAppliesCapabilities(t *testing.T) {
	dir := t.TempDir()
	base := writeTestFile(t, dir, "settings.json", baseSettings)
	caps := writeTestFile(t, dir, "capabilities.json", `{
	  "disableLocalTools": true,
	  "disableWebTools": true,
	  "disableSlashCommands": true,
	  "allowedTools": ["mcp(sandbox/read_file)", "mcp(sandbox/list_files)"]
	}`)

	raw, err := buildAgySettings(base, caps)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if _, ok := got["$schema"]; ok {
		t.Error("$schema must be removed")
	}
	if got["toolPermission"] != "request-review" {
		t.Errorf("unrelated base settings must be kept: %v", got["toolPermission"])
	}
	if got["disableSlashCommands"] != true {
		t.Error("disableSlashCommands not applied")
	}
	perms := got["permissions"].(map[string]any)
	if allow := toStrings(perms["allow"]); !slices.Equal(allow, []string{"mcp(sandbox/read_file)", "mcp(sandbox/list_files)"}) {
		t.Errorf("allow = %v", allow)
	}
	deny := toStrings(perms["deny"])
	for _, rule := range append(append([]string{"custom(*)"}, agyLocalToolDenyRules...), agyWebToolDenyRules...) {
		if !slices.Contains(deny, rule) {
			t.Errorf("deny %v missing %s", deny, rule)
		}
	}
	if n := len(deny); n != 7 {
		t.Errorf("deny has duplicates or extras: %v", deny)
	}
}

func TestBuildAgySettingsNeverLoosensBase(t *testing.T) {
	dir := t.TempDir()
	base := writeTestFile(t, dir, "settings.json", `{"disableSlashCommands": true, "permissions": {"deny": ["command(*)"]}}`)
	caps := writeTestFile(t, dir, "capabilities.json", `{"disableLocalTools": false, "disableSlashCommands": false}`)

	raw, err := buildAgySettings(base, caps)
	if err != nil {
		t.Fatal(err)
	}
	s := string(raw)
	if !strings.Contains(s, `"disableSlashCommands": true`) || !strings.Contains(s, `"command(*)"`) {
		t.Fatalf("capabilities loosened base settings: %s", s)
	}
	// No allowedTools: the base allow list (absent here) is left alone.
	if strings.Contains(s, `"allow"`) {
		t.Fatalf("allow list invented: %s", s)
	}
}

func TestBuildAgySettingsWithoutCapabilitiesKeepsBase(t *testing.T) {
	dir := t.TempDir()
	base := writeTestFile(t, dir, "settings.json", baseSettings)
	raw, err := buildAgySettings(base, filepath.Join(dir, "missing.json"))
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if allow := toStrings(got["permissions"].(map[string]any)["allow"]); !slices.Equal(allow, []string{"mcp(sandbox/*)"}) {
		t.Fatalf("allow = %v", allow)
	}
}

func TestBuildAgySettingsRejectsBadCapabilities(t *testing.T) {
	dir := t.TempDir()
	base := writeTestFile(t, dir, "settings.json", baseSettings)
	for name, content := range map[string]string{
		"unknown field": `{"allowEverything": true}`,
		"not JSON":      `{`,
		"empty tool":    `{"allowedTools": [" "]}`,
	} {
		caps := writeTestFile(t, dir, "capabilities.json", content)
		if _, err := buildAgySettings(base, caps); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestSeedHomeRendersCapabilities(t *testing.T) {
	root := t.TempDir()
	taskCfg := filepath.Join(root, "task-cfg")
	if err := os.MkdirAll(taskCfg, 0o755); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, taskCfg, "mcp_config.json", `{"mcpServers":{"sandbox":{"serverUrl":"http://router/mcp"}}}`)
	writeTestFile(t, taskCfg, "GEMINI.md", "# policy")
	writeTestFile(t, taskCfg, "capabilities.json", `{"disableWebTools": true, "allowedTools": ["mcp(sandbox/read_file)"]}`)
	base := writeTestFile(t, root, "settings.json", `{"permissions": {"allow": ["mcp(sandbox/*)"]}}`)
	home := filepath.Join(root, "home")

	if err := seedHome(seedConfig{HomeDir: home, TaskCfgDir: taskCfg, SettingsFile: base}); err != nil {
		t.Fatal(err)
	}
	assertJSONFileEqual(t, seededSettingsPath(home), `{"permissions": {
	  "allow": ["mcp(sandbox/read_file)"],
	  "deny": ["read_url(*)", "execute_url(*)", "download_url(*)"]
	}}`)
}

func TestBuildAgyArgsWithOutputSchema(t *testing.T) {
	got, err := buildAgyArgs("/usr/local/bin/agy", "/home/agy/settings.json", "/task-cfg/output_schema.json", func(k string) string {
		return map[string]string{
			"TASK_PROMPT":       "review",
			"AGY_OUTPUT_FORMAT": "text", // ignored: the schema requires JSON
			"AGY_MODEL":         "m",
		}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"/usr/local/bin/agy", "-p", "review",
		"--settings", "/home/agy/settings.json",
		"--disable-slash-commands",
		"--model", "m",
		"--output-format", "json", "--json-schema", "/task-cfg/output_schema.json",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("args = %q\nwant   %q", got, want)
	}
}

func toStrings(v any) []string {
	items, _ := v.([]any)
	out := make([]string, 0, len(items))
	for _, it := range items {
		out = append(out, it.(string))
	}
	return out
}
