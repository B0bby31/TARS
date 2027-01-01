package harness

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

type tarEntry struct {
	name     string
	typeflag byte
	body     string
	linkname string
	mode     int64
}

func makeTarGz(t *testing.T, entries []tarEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, e := range entries {
		mode := e.mode
		if mode == 0 {
			if e.typeflag == tar.TypeDir {
				mode = 0o755
			} else {
				mode = 0o644
			}
		}
		if err := tw.WriteHeader(&tar.Header{
			Name: e.name, Mode: mode, Size: int64(len(e.body)), Typeflag: e.typeflag, Linkname: e.linkname,
		}); err != nil {
			t.Fatal(err)
		}
		if e.typeflag == tar.TypeReg {
			if _, err := tw.Write([]byte(e.body)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func fakeAgyScript(t *testing.T, dir, version string) string {
	t.Helper()
	p := filepath.Join(dir, "agy")
	if err := os.WriteFile(p, []byte("#!/bin/sh\necho "+version+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestSupported(t *testing.T) {
	if !Supported(NameClaude) || !Supported(NameAgy) || Supported("unknown") {
		t.Fatal("unexpected Supported results")
	}
	if !slices.Equal(SupportedNames(), []string{"agy", "claude"}) {
		t.Fatalf("SupportedNames = %v", SupportedNames())
	}
}

func TestSanitizeEnv(t *testing.T) {
	base := []string{
		"PATH=/usr/bin",
		"TARS_ATTACH_TOKEN=secret-attach",
		"ANTHROPIC_API_KEY=old-anthropic",
		"CLAUDE_CODE_OAUTH_TOKEN=old-claude-oauth",
		"GEMINI_API_KEY=old-gemini",
		"GOOGLE_API_KEY=old-google",
		"CUSTOM=keep",
	}
	got := SanitizeEnv(base, map[string]string{"ANTHROPIC_API_KEY": "new-anthropic", "EXTRA": "1"})
	want := []string{"PATH=/usr/bin", "CUSTOM=keep", "ANTHROPIC_API_KEY=new-anthropic", "EXTRA=1"}
	if !slices.Equal(got, want) {
		t.Fatalf("SanitizeEnv = %v, want %v", got, want)
	}
}

func TestCheckAgyVersion(t *testing.T) {
	for _, ok := range []string{"1.5.30", "1.6.4\n", "agy v2.0.0", "1.5.31-rc1", "1.10.0", "1.5.30+build.7", "1.6.0-rc1"} {
		if err := CheckAgyVersion(ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "1.5.29", "1.4.99", "0.9.0", "latest", "1.5", "1.x.3", "1.5.30-rc1", "v1.5.30-beta.2", "1.5.30rc1", "1.5.29+build.7"} {
		if err := CheckAgyVersion(bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestExtractTarGzRejectsTraversalAndChainedLinks(t *testing.T) {
	cases := map[string][]tarEntry{
		"relative traversal": {{name: "../escape.txt", typeflag: tar.TypeReg, body: "bad"}},
		"absolute path":      {{name: "/etc/passwd", typeflag: tar.TypeReg, body: "bad"}},
		"escaping symlink":   {{name: "link", typeflag: tar.TypeSymlink, linkname: "../../outside"}},
		"absolute symlink":   {{name: "link", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"}},
		"chained escape": {
			{name: "p", typeflag: tar.TypeSymlink, linkname: "."},
			{name: "p/q", typeflag: tar.TypeSymlink, linkname: ".."},
			{name: "q/evil.txt", typeflag: tar.TypeReg, body: "bad"},
		},
	}
	for name, entries := range cases {
		t.Run(name, func(t *testing.T) {
			dest := filepath.Join(t.TempDir(), "outer", "dest")
			if err := ExtractTarGzBytes(makeTarGz(t, entries), dest, MaxTarExtractBytes); err == nil {
				t.Fatalf("expected error for %s", name)
			}
			outer, err := os.ReadDir(filepath.Dir(dest))
			if err != nil || len(outer) != 1 {
				t.Fatalf("escaped destination: %v (%v)", outer, err)
			}
		})
	}
}

func TestExtractTarGzEnforcesPrivateModes(t *testing.T) {
	dest := t.TempDir()
	raw := makeTarGz(t, []tarEntry{
		{name: ".gemini/", typeflag: tar.TypeDir, mode: 0o755},
		{name: ".gemini/oauth_creds.json", typeflag: tar.TypeReg, body: "secret", mode: 0o644},
		{name: ".gemini/current", typeflag: tar.TypeSymlink, linkname: "oauth_creds.json"},
	})
	if err := ExtractTarGzBytes(raw, dest, MaxTarExtractBytes); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(filepath.Join(dest, ".gemini")); err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf(".gemini mode = %v, %v", info.Mode().Perm(), err)
	}
	if info, err := os.Stat(filepath.Join(dest, ".gemini/oauth_creds.json")); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("oauth_creds.json mode = %v, %v", info.Mode().Perm(), err)
	}
}

func TestRenderAgySettings(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "settings.json")
	if err := os.WriteFile(base, []byte(`{
		"$schema": "https://example.invalid/schema.json",
		"allowNonWorkspaceAccess": false,
		"permissions": {
			"allow": ["read_file(*)", "mcp(hands/*)"],
			"deny": ["command(*)"]
		}
	}`), 0o444); err != nil {
		t.Fatal(err)
	}

	raw, err := RenderAgySettings(base, Capabilities{WorkspaceRead: false, WebTools: false, SlashCommands: false})
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if _, ok := got["$schema"]; ok {
		t.Error("$schema should be stripped")
	}
	if got["disableSlashCommands"] != true {
		t.Error("disableSlashCommands should be true")
	}
	perms := got["permissions"].(map[string]any)
	allow := perms["allow"].([]any)
	if len(allow) != 1 || allow[0] != "mcp(hands/*)" {
		t.Errorf("allow = %v, want [mcp(hands/*)]", allow)
	}
	deny := perms["deny"].([]any)
	for _, want := range []string{"command(*)", "write_file(*)", "read_file(*)", "read_url(*)", "execute_url(*)", "download_url(*)"} {
		found := false
		for _, d := range deny {
			if d == want {
				found = true
			}
		}
		if !found {
			t.Errorf("deny missing %s: %v", want, deny)
		}
	}

	// With WorkspaceRead and WebTools enabled, command(*) and write_file(*) stay denied.
	raw2, err := RenderAgySettings(base, Capabilities{WorkspaceRead: true, WebTools: true, SlashCommands: true})
	if err != nil {
		t.Fatal(err)
	}
	var got2 map[string]any
	if err := json.Unmarshal(raw2, &got2); err != nil {
		t.Fatal(err)
	}
	perms2 := got2["permissions"].(map[string]any)
	if got2["disableSlashCommands"] == true {
		t.Error("disableSlashCommands should not be forced when SlashCommands=true")
	}
	if len(perms2["allow"].([]any)) != 2 {
		t.Errorf("expected read_file(*) kept in allow: %v", perms2["allow"])
	}
	deny2 := perms2["deny"].([]any)
	for _, want := range []string{"command(*)", "write_file(*)"} {
		found := false
		for _, d := range deny2 {
			if d == want {
				found = true
			}
		}
		if !found {
			t.Errorf("deny2 missing %s: %v", want, deny2)
		}
	}
}

func TestStageClaude(t *testing.T) {
	tmp := t.TempDir()
	home := filepath.Join(tmp, "home")
	state := filepath.Join(tmp, "state")
	if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatal(err)
	}
	launch, err := Stage(NameClaude,
		&Credential{
			Harness: NameClaude,
			Env:     map[string]string{"ANTHROPIC_API_KEY": "sk-ant-test"},
			Files:   map[string][]byte{".claude/.credentials.json": []byte(`{"ok":true}`)},
		},
		&SessionBundle{
			Skills: []BundleFile{{Path: "review/SKILL.md", Content: []byte("# Review")}},
			Rules:  []BundleFile{{Path: "strict.md", Content: []byte("# Strict")}},
		},
		StageConfig{
			HomeDir:   home,
			StateDir:  state,
			ClaudeBin: "/custom/claude-agent-acp",
			BaseEnv:   []string{"PATH=/usr/bin", "GEMINI_API_KEY=leak", "TARS_ATTACH_TOKEN=leak"},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(launch.Command, []string{"/custom/claude-agent-acp"}) {
		t.Fatalf("command = %v", launch.Command)
	}
	if !slices.Equal(launch.Env, []string{"PATH=/usr/bin", "ANTHROPIC_API_KEY=sk-ant-test"}) {
		t.Fatalf("env = %v", launch.Env)
	}
	if target, err := os.Readlink(filepath.Join(home, ".claude", "projects")); err != nil || target != filepath.Join(state, "claude-projects") {
		t.Fatalf("projects symlink = %q, %v", target, err)
	}
	for rel, want := range map[string]string{
		".claude/.credentials.json":     `{"ok":true}`,
		".claude/skills/review/SKILL.md": "# Review",
		".claude/rules/strict.md":       "# Strict",
	} {
		data, err := os.ReadFile(filepath.Join(home, rel))
		if err != nil || string(data) != want {
			t.Errorf("%s = %q, %v; want %q", rel, data, err, want)
		}
	}
}

func TestStageAgy(t *testing.T) {
	tmp := t.TempDir()
	binDir := filepath.Join(tmp, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Old agy is refused before creating $HOME.
	oldBin := fakeAgyScript(t, binDir, "1.5.29")
	home := filepath.Join(tmp, "home")
	if _, err := Stage(NameAgy, nil, nil, StageConfig{HomeDir: home, AgyBin: oldBin}); err == nil {
		t.Fatal("old agy was accepted")
	}
	if _, err := os.Stat(home); !os.IsNotExist(err) {
		t.Fatalf("home should not exist after refusing old agy: %v", err)
	}

	goodBin := fakeAgyScript(t, binDir, "1.6.4")
	state := filepath.Join(tmp, "state")
	if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatal(err)
	}
	baseSettings := filepath.Join(tmp, "settings.json")
	if err := os.WriteFile(baseSettings, []byte(`{"permissions":{"allow":["read_file(*)"],"deny":["command(*)"]}}`), 0o444); err != nil {
		t.Fatal(err)
	}
	oauth := makeTarGz(t, []tarEntry{
		{name: ".gemini/oauth_creds.json", typeflag: tar.TypeReg, body: `{"tok":"ok"}`},
		{name: ".gemini/config/mcp_config.json", typeflag: tar.TypeReg, body: `{"stale":true}`},
		{name: ".gemini/GEMINI.md", typeflag: tar.TypeReg, body: "stale policy"},
		{name: ".gemini/config/rules/old.md", typeflag: tar.TypeReg, body: "stale rule"},
		{name: ".gemini/config/skills/old/SKILL.md", typeflag: tar.TypeReg, body: "stale skill"},
	})
	launch, err := Stage(NameAgy,
		&Credential{Harness: NameAgy, OAuthBundle: oauth, Env: map[string]string{"GEMINI_API_KEY": "gem-1"}},
		&SessionBundle{
			Policy:       "# Session Policy",
			Capabilities: Capabilities{WorkspaceRead: true, WebTools: false, SlashCommands: false},
			Skills:       []BundleFile{{Path: "sec/SKILL.md", Content: []byte("# Sec")}},
			Rules:        []BundleFile{{Path: "ro.md", Content: []byte("# RO")}},
		},
		StageConfig{
			HomeDir:          home,
			StateDir:         state,
			BaseSettingsFile: baseSettings,
			AgyBin:           goodBin,
			BaseEnv:          []string{"PATH=/usr/bin", "ANTHROPIC_API_KEY=leak", "TARS_ATTACH_TOKEN=leak"},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	wantCmd := []string{goodBin, "--settings", SeededAgySettingsPath(home), "acp", "--disable-telemetry"}
	if !slices.Equal(launch.Command, wantCmd) {
		t.Fatalf("command = %v, want %v", launch.Command, wantCmd)
	}
	if !slices.Equal(launch.Env, []string{"PATH=/usr/bin", "GEMINI_API_KEY=gem-1"}) {
		t.Fatalf("env = %v", launch.Env)
	}
	if target, err := os.Readlink(filepath.Join(home, ".gemini", "antigravity-cli", "conversations")); err != nil || target != filepath.Join(state, "agy-conversations") {
		t.Fatalf("conversations symlink = %q, %v", target, err)
	}
	if _, err := os.Stat(filepath.Join(home, ".gemini", "config", "mcp_config.json")); !os.IsNotExist(err) {
		t.Fatalf("stale mcp_config.json kept: %v", err)
	}
	if _, err := os.Stat(filepath.Join(home, ".gemini", "config", "rules", "old.md")); !os.IsNotExist(err) {
		t.Fatalf("stale rule kept: %v", err)
	}
	if _, err := os.Stat(filepath.Join(home, ".gemini", "config", "skills", "old")); !os.IsNotExist(err) {
		t.Fatalf("stale skill kept: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(home, ".gemini", "GEMINI.md")); err != nil || string(data) != "# Session Policy" {
		t.Fatalf("GEMINI.md = %q, %v", data, err)
	}
	if info, err := os.Stat(filepath.Join(home, ".gemini", "antigravity-cli", "mcp")); err != nil || info.Mode().Perm() != 0o500 {
		t.Fatalf("mcp dir mode = %v, %v", info.Mode().Perm(), err)
	}
	if data, err := os.ReadFile(filepath.Join(home, ".gemini", "oauth_creds.json")); err != nil || string(data) != `{"tok":"ok"}` {
		t.Fatalf("oauth_creds.json = %q, %v", data, err)
	}
}

func TestStageRejectsInvalidHarnessAndMismatch(t *testing.T) {
	home := t.TempDir()
	if _, err := Stage("nope", nil, nil, StageConfig{HomeDir: home}); err == nil {
		t.Fatal("unknown harness accepted")
	}
	if _, err := Stage(NameClaude, &Credential{Harness: NameAgy}, nil, StageConfig{HomeDir: home}); err == nil {
		t.Fatal("mismatched credential accepted")
	}
	if _, err := Stage(NameClaude, nil, nil, StageConfig{}); err == nil {
		t.Fatal("empty home accepted")
	}
}

func TestBuildSessionMeta(t *testing.T) {
	if got := BuildSessionMeta(NameAgy, SessionBundle{Policy: "ignored"}); got != nil {
		t.Fatalf("agy session meta = %s, want nil", got)
	}
	raw := BuildSessionMeta(NameClaude, SessionBundle{
		Policy:       "Use hands.",
		Capabilities: Capabilities{WorkspaceRead: true},
	})
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"systemPrompt": map[string]any{"append": "Use hands."},
		"claudeCode": map[string]any{
			"options": map[string]any{
				"tools":           []any{"Read", "Grep", "Glob"},
				"settingSources":  []any{},
				"strictMcpConfig": true,
			},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("claude meta = %v, want %v", got, want)
	}
	rawNoRead := BuildSessionMeta(NameClaude, SessionBundle{Capabilities: Capabilities{WorkspaceRead: false}})
	if strings.Contains(string(rawNoRead), "systemPrompt") || !strings.Contains(string(rawNoRead), `"tools":[]`) {
		t.Fatalf("claude no-read meta = %s", rawNoRead)
	}
}
