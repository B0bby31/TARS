// Package harness defines the stdlib-only adapter registry shared by
// tars-orchestrator and tars-brain-runner for staging supported agent
// harnesses at runtime and rendering harness-specific ACP options.
package harness

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
)

const (
	// NameClaude selects @agentclientprotocol/claude-agent-acp.
	NameClaude = "claude"
	// NameAgy selects agy acp.
	NameAgy = "agy"

	DefaultClaudeBin    = "/usr/local/bin/claude-agent-acp"
	DefaultAgyBin       = "/usr/local/bin/agy"
	DefaultSettingsFile = "/app/settings.json"

	// MaxTarExtractBytes bounds extracted OAuth seed archives.
	MaxTarExtractBytes int64 = 64 << 20
	// MaxSkillBytes bounds staged skill and rule files per session.
	MaxSkillBytes int64 = 16 << 20
)

// Credential holds the runtime credential material for a single harness.
type Credential struct {
	Harness     string            `json:"harness"`
	Env         map[string]string `json:"env,omitempty"`
	Files       map[string][]byte `json:"files,omitempty"`
	OAuthBundle []byte            `json:"oauthBundle,omitempty"`
}

// Capabilities declares harness-agnostic Brain tool restrictions.
type Capabilities struct {
	WorkspaceRead bool `json:"workspaceRead"`
	WebTools      bool `json:"webTools"`
	SlashCommands bool `json:"slashCommands"`
}

// BundleFile is one skill or rule file relative to its destination root.
type BundleFile struct {
	Path    string `json:"path"`
	Content []byte `json:"content"`
}

// SessionBundle carries a session's resolved policy, capabilities, and
// ConfigMap-backed skills/rules from the orchestrator to the Brain.
type SessionBundle struct {
	Profile      string       `json:"profile,omitempty"`
	Policy       string       `json:"policy,omitempty"`
	Capabilities Capabilities `json:"capabilities"`
	Skills       []BundleFile `json:"skills,omitempty"`
	Rules        []BundleFile `json:"rules,omitempty"`
}

// StageConfig configures runtime staging of a harness inside the Brain.
type StageConfig struct {
	HomeDir          string
	StateDir         string
	BaseSettingsFile string
	ClaudeBin        string
	AgyBin           string
	BaseEnv          []string
}

// Launch is the resolved command and sanitized environment for a harness.
type Launch struct {
	Command []string
	Env     []string
}

// Supported reports whether name is a built-in harness adapter.
func Supported(name string) bool {
	return name == NameClaude || name == NameAgy
}

// SupportedNames returns all built-in harness names in sorted order.
func SupportedNames() []string {
	return []string{NameAgy, NameClaude}
}

// strippedEnvKeys are never inherited by a harness process from the runner's
// base environment.
var strippedEnvKeys = map[string]bool{
	"TARS_ATTACH_TOKEN":       true,
	"ANTHROPIC_API_KEY":       true,
	"CLAUDE_CODE_OAUTH_TOKEN": true,
	"GEMINI_API_KEY":          true,
	"GOOGLE_API_KEY":          true,
}

// SanitizeEnv removes attach and provider credential variables (and any key
// present in extra) from base, then appends extra in deterministic key order.
func SanitizeEnv(base []string, extra map[string]string) []string {
	out := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		key, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if strippedEnvKeys[key] {
			continue
		}
		if extra != nil {
			if _, override := extra[key]; override {
				continue
			}
		}
		out = append(out, kv)
	}
	if len(extra) > 0 {
		keys := make([]string, 0, len(extra))
		for k := range extra {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			out = append(out, k+"="+extra[k])
		}
	}
	return out
}

// Stage prepares $HOME, optional hibernation symlinks, credentials, policy,
// skills/rules, and settings for the chosen harness, returning its launch
// command and sanitized environment.
func Stage(harnessName string, cred *Credential, bundle *SessionBundle, cfg StageConfig) (Launch, error) {
	if !Supported(harnessName) {
		return Launch{}, fmt.Errorf("unsupported harness %q", harnessName)
	}
	if cfg.HomeDir == "" {
		return Launch{}, errors.New("home directory must not be empty")
	}
	if cred != nil && cred.Harness != "" && cred.Harness != harnessName {
		return Launch{}, fmt.Errorf("credential is for harness %q, not %q", cred.Harness, harnessName)
	}
	var credEnv map[string]string
	var credFiles map[string][]byte
	var oauthBundle []byte
	if cred != nil {
		credEnv = cred.Env
		credFiles = cred.Files
		oauthBundle = cred.OAuthBundle
	}
	var b SessionBundle
	if bundle != nil {
		b = *bundle
	}
	switch harnessName {
	case NameClaude:
		return stageClaude(credEnv, credFiles, b, cfg)
	case NameAgy:
		return stageAgy(credEnv, credFiles, oauthBundle, b, cfg)
	default:
		return Launch{}, fmt.Errorf("unsupported harness %q", harnessName)
	}
}

func stageClaude(credEnv map[string]string, credFiles map[string][]byte, b SessionBundle, cfg StageConfig) (Launch, error) {
	claudeDir := filepath.Join(cfg.HomeDir, ".claude")
	if err := os.MkdirAll(claudeDir, 0o700); err != nil {
		return Launch{}, fmt.Errorf("create %s: %w", claudeDir, err)
	}
	if cfg.StateDir != "" {
		if err := linkStateDir(cfg.StateDir, "claude-projects", filepath.Join(claudeDir, "projects")); err != nil {
			return Launch{}, err
		}
	}
	if err := writeContainedFiles(cfg.HomeDir, credFiles, 0o600, 0); err != nil {
		return Launch{}, fmt.Errorf("write claude credential files: %w", err)
	}
	remaining := MaxSkillBytes
	if err := writeContainedBundle(filepath.Join(claudeDir, "skills"), b.Skills, &remaining); err != nil {
		return Launch{}, fmt.Errorf("stage claude skills: %w", err)
	}
	if err := writeContainedBundle(filepath.Join(claudeDir, "rules"), b.Rules, &remaining); err != nil {
		return Launch{}, fmt.Errorf("stage claude rules: %w", err)
	}
	bin := cfg.ClaudeBin
	if bin == "" {
		bin = DefaultClaudeBin
	}
	return Launch{
		Command: []string{bin},
		Env:     SanitizeEnv(cfg.BaseEnv, credEnv),
	}, nil
}

func stageAgy(credEnv map[string]string, credFiles map[string][]byte, oauthBundle []byte, b SessionBundle, cfg StageConfig) (Launch, error) {
	bin := cfg.AgyBin
	if bin == "" {
		bin = DefaultAgyBin
	}
	// Refuse an old agy before touching $HOME or writing any credential.
	out, err := exec.Command(bin, "--version").Output()
	if err != nil {
		return Launch{}, fmt.Errorf("ask %s for its version: %w", bin, err)
	}
	if err := CheckAgyVersion(string(out)); err != nil {
		return Launch{}, err
	}

	geminiDir := filepath.Join(cfg.HomeDir, ".gemini")
	geminiConfigDir := filepath.Join(geminiDir, "config")
	agyCliDir := filepath.Join(geminiDir, "antigravity-cli")
	for _, dir := range []string{geminiConfigDir, agyCliDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return Launch{}, fmt.Errorf("create directory %s: %w", dir, err)
		}
	}
	if cfg.StateDir != "" {
		if err := linkStateDir(cfg.StateDir, "agy-conversations", filepath.Join(agyCliDir, "conversations")); err != nil {
			return Launch{}, err
		}
	}
	if len(oauthBundle) > 0 {
		if err := ExtractTarGzBytes(oauthBundle, cfg.HomeDir, MaxTarExtractBytes); err != nil {
			return Launch{}, fmt.Errorf("extract agy oauth bundle: %w", err)
		}
	}
	if err := writeContainedFiles(cfg.HomeDir, credFiles, 0o600, 0); err != nil {
		return Launch{}, fmt.Errorf("write agy credential files: %w", err)
	}

	// Only the login is kept from an OAuth bundle: MCP servers arrive in
	// session/new, and policy, rules, and skills come from the session bundle.
	policyDst := filepath.Join(geminiDir, "GEMINI.md")
	for _, stale := range []string{
		filepath.Join(geminiConfigDir, "mcp_config.json"),
		policyDst,
		filepath.Join(geminiConfigDir, "rules"),
		filepath.Join(geminiConfigDir, "skills"),
	} {
		if err := os.RemoveAll(stale); err != nil {
			return Launch{}, fmt.Errorf("remove %s: %w", stale, err)
		}
	}
	if b.Policy != "" {
		if err := os.WriteFile(policyDst, []byte(b.Policy), 0o600); err != nil {
			return Launch{}, fmt.Errorf("write policy %s: %w", policyDst, err)
		}
	}
	remaining := MaxSkillBytes
	if err := writeContainedBundle(filepath.Join(geminiConfigDir, "skills"), b.Skills, &remaining); err != nil {
		return Launch{}, fmt.Errorf("stage agy skills: %w", err)
	}
	if err := writeContainedBundle(filepath.Join(geminiConfigDir, "rules"), b.Rules, &remaining); err != nil {
		return Launch{}, fmt.Errorf("stage agy rules: %w", err)
	}

	settingsFile := cfg.BaseSettingsFile
	if settingsFile == "" {
		settingsFile = DefaultSettingsFile
	}
	settings, err := RenderAgySettings(settingsFile, b.Capabilities)
	if err != nil {
		return Launch{}, fmt.Errorf("render agy settings: %w", err)
	}
	settingsPath := SeededAgySettingsPath(cfg.HomeDir)
	if err := os.WriteFile(settingsPath, settings, 0o600); err != nil {
		return Launch{}, fmt.Errorf("write agy settings: %w", err)
	}

	// Make mcp schema cache directory read-only (0500) so agy falls back to
	// eager MCP tool loading without needing local read_file access.
	mcpCacheDir := filepath.Join(agyCliDir, "mcp")
	if err := os.RemoveAll(mcpCacheDir); err != nil {
		return Launch{}, fmt.Errorf("reset mcp cache dir %s: %w", mcpCacheDir, err)
	}
	if err := os.MkdirAll(mcpCacheDir, 0o700); err != nil {
		return Launch{}, fmt.Errorf("create mcp cache dir %s: %w", mcpCacheDir, err)
	}
	if err := os.Chmod(mcpCacheDir, 0o500); err != nil {
		return Launch{}, fmt.Errorf("chmod mcp cache dir %s: %w", mcpCacheDir, err)
	}

	return Launch{
		Command: []string{bin, "--settings", settingsPath, "acp", "--disable-telemetry"},
		Env:     SanitizeEnv(cfg.BaseEnv, credEnv),
	}, nil
}

// linkStateDir symlinks linkPath to <stateDir>/<subdir> when stateDir exists.
func linkStateDir(stateDir, subdir, linkPath string) error {
	info, err := os.Stat(stateDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("stat state dir %s: %w", stateDir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("state dir %s is not a directory", stateDir)
	}
	target := filepath.Join(stateDir, subdir)
	if err := os.MkdirAll(target, 0o700); err != nil {
		return fmt.Errorf("create state dir %s: %w", target, err)
	}
	if err := os.MkdirAll(filepath.Dir(linkPath), 0o700); err != nil {
		return fmt.Errorf("create parent dir for %s: %w", linkPath, err)
	}
	if err := os.Remove(linkPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("clear existing path %s: %w", linkPath, err)
	}
	if err := os.Symlink(target, linkPath); err != nil {
		return fmt.Errorf("symlink %s -> %s: %w", linkPath, target, err)
	}
	return nil
}

func writeContainedFiles(destDir string, files map[string][]byte, mode os.FileMode, remaining int64) error {
	if len(files) == 0 {
		return nil
	}
	cleanDest, err := filepath.Abs(destDir)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(cleanDest, 0o700); err != nil {
		return err
	}
	root, err := os.OpenRoot(cleanDest)
	if err != nil {
		return err
	}
	defer root.Close()
	keys := make([]string, 0, len(files))
	for k := range files {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		data := files[k]
		if remaining > 0 {
			if int64(len(data)) > remaining {
				return fmt.Errorf("files exceed max size (%d bytes)", MaxSkillBytes)
			}
			remaining -= int64(len(data))
		}
		target, isRoot, err := resolveArchivePath(cleanDest, k)
		if err != nil {
			return err
		}
		if isRoot {
			return fmt.Errorf("invalid file path %q", k)
		}
		rel, err := filepath.Rel(cleanDest, target)
		if err != nil {
			return err
		}
		if err := root.MkdirAll(filepath.Dir(rel), 0o700); err != nil {
			return err
		}
		f, err := root.OpenFile(rel, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
		if err != nil {
			return err
		}
		_, writeErr := f.Write(data)
		chmodErr := f.Chmod(mode)
		closeErr := f.Close()
		if writeErr != nil {
			return writeErr
		}
		if chmodErr != nil {
			return chmodErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}

func writeContainedBundle(destDir string, files []BundleFile, remaining *int64) error {
	if len(files) == 0 {
		return nil
	}
	m := make(map[string][]byte, len(files))
	for _, f := range files {
		cleaned := path.Clean(strings.TrimPrefix(filepath.ToSlash(f.Path), "/"))
		if cleaned == "." || cleaned == "" {
			return fmt.Errorf("invalid bundle file path %q", f.Path)
		}
		if int64(len(f.Content)) > *remaining {
			return fmt.Errorf("skill bundle exceeds max size (%d bytes)", MaxSkillBytes)
		}
		*remaining -= int64(len(f.Content))
		m[f.Path] = f.Content
	}
	return writeContainedFiles(destDir, m, 0o600, 0)
}

// BuildSessionMeta maps a harness-agnostic SessionBundle into ACP session/new
// _meta for harnesses that take options there. Harnesses configured through
// staged home files (such as agy) return nil.
func BuildSessionMeta(harnessName string, bundle SessionBundle) json.RawMessage {
	if harnessName != NameClaude {
		return nil
	}
	tools := []string{}
	if bundle.Capabilities.WorkspaceRead {
		tools = []string{"Read", "Grep", "Glob"}
	}
	meta := map[string]any{
		"claudeCode": map[string]any{
			"options": map[string]any{
				"tools":           tools,
				"settingSources":  []string{},
				"strictMcpConfig": true,
			},
		},
	}
	if strings.TrimSpace(bundle.Policy) != "" {
		meta["systemPrompt"] = map[string]any{
			"append": bundle.Policy,
		}
	}
	raw, _ := json.Marshal(meta)
	return raw
}
