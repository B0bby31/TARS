package hands

import (
	"fmt"
	"strconv"
	"strings"
)

// Config holds runtime configuration for the tars-hands MCP execution server.
type Config struct {
	WorkspaceRoot         string
	RepoDir               string
	RepoURL               string
	RepoBranch            string
	GitAuthorName         string
	GitAuthorEmail        string
	MCPHost               string
	MCPPort               int
	MCPPath               string
	CommandTimeoutSeconds int
	MaxOutputBytes        int
	LogLevel              string
	// ReadOnly (HANDS_READ_ONLY) removes write_file, edit_file and run_command:
	// they are not registered on the MCP server and are rejected if called.
	// Prepare makes Hands start with an empty workspace and wait for the
	// runner's prepare request, as in a session sandbox.
	Prepare  bool
	ReadOnly bool
	// ProtectedPaths (PROTECTED_PATHS, comma-separated globs) are paths that
	// write_file and edit_file refuse to modify. AlwaysProtectedPaths are added
	// unconditionally.
	ProtectedPaths []string
}

// AlwaysProtectedPaths are protected regardless of PROTECTED_PATHS: file tools
// must never edit git internals (hooks, config, credentials helpers). ".git"
// has no slash, so it matches a .git directory at any depth (submodules,
// nested clones) and everything beneath it, but not .gitignore or .github.
var AlwaysProtectedPaths = []string{".git"}

// LoadConfig loads Config from getenv, applying defaults and range validation.
func LoadConfig(getenv func(string) string) (Config, error) {
	if getenv == nil {
		getenv = func(string) string { return "" }
	}

	cfg := Config{
		WorkspaceRoot:         envOrDefault(getenv, "WORKSPACE_ROOT", "/workspace"),
		RepoDir:               envOrDefault(getenv, "REPO_DIR", "/workspace/repo"),
		RepoURL:               strings.TrimSpace(getenv("REPO_URL")),
		RepoBranch:            strings.TrimSpace(getenv("REPO_BRANCH")),
		GitAuthorName:         envOrDefault(getenv, "GIT_AUTHOR_NAME", "Antigravity Agent"),
		GitAuthorEmail:        envOrDefault(getenv, "GIT_AUTHOR_EMAIL", "agy-bot@users.noreply.github.com"),
		MCPHost:               envOrDefault(getenv, "MCP_HOST", "0.0.0.0"),
		MCPPort:               8000,
		MCPPath:               ensureLeadingSlash(envOrDefault(getenv, "MCP_PATH", "/mcp")),
		CommandTimeoutSeconds: 120,
		MaxOutputBytes:        65536,
		LogLevel:              strings.ToUpper(envOrDefault(getenv, "LOG_LEVEL", "INFO")),
	}

	var err error
	if cfg.MCPPort, err = parseIntRange(getenv, "MCP_PORT", cfg.MCPPort, 1, 65535); err != nil {
		return Config{}, err
	}
	if cfg.CommandTimeoutSeconds, err = parseIntRange(getenv, "COMMAND_TIMEOUT_SECONDS", cfg.CommandTimeoutSeconds, 1, 1800); err != nil {
		return Config{}, err
	}
	if cfg.MaxOutputBytes, err = parseIntRange(getenv, "MAX_OUTPUT_BYTES", cfg.MaxOutputBytes, 1024, 1048576); err != nil {
		return Config{}, err
	}
	if cfg.ReadOnly, err = parseBool(getenv, "HANDS_READ_ONLY", false); err != nil {
		return Config{}, err
	}
	if cfg.Prepare, err = parseBool(getenv, "HANDS_PREPARE", false); err != nil {
		return Config{}, err
	}
	if cfg.ProtectedPaths, err = parseProtectedPaths(getenv("PROTECTED_PATHS")); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func envOrDefault(getenv func(string) string, key, fallback string) string {
	if val := strings.TrimSpace(getenv(key)); val != "" {
		return val
	}
	return fallback
}

func ensureLeadingSlash(path string) string {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return "/mcp"
	}
	if strings.HasPrefix(trimmed, "/") {
		return trimmed
	}
	return "/" + trimmed
}

func parseIntRange(getenv func(string) string, key string, fallback, minVal, maxVal int) (int, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback, nil
	}
	val, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s=%q is not a valid integer: %w", key, raw, err)
	}
	if val < minVal || val > maxVal {
		return 0, fmt.Errorf("%s=%d must be between %d and %d", key, val, minVal, maxVal)
	}
	return val, nil
}

// parseBool accepts only explicit boolean spellings so a typo in a security
// setting (e.g. HANDS_READ_ONLY=ture) fails startup instead of defaulting open.
func parseBool(getenv func(string) string, key string, fallback bool) (bool, error) {
	raw := strings.ToLower(strings.TrimSpace(getenv(key)))
	switch raw {
	case "":
		return fallback, nil
	case "true", "1", "yes":
		return true, nil
	case "false", "0", "no":
		return false, nil
	default:
		return false, fmt.Errorf("%s=%q is not a valid boolean (use true or false)", key, getenv(key))
	}
}

// parseProtectedPaths parses a comma-separated glob list and appends
// AlwaysProtectedPaths. Patterns are validated up front.
func parseProtectedPaths(raw string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	add := func(p string) error {
		raw := strings.TrimSpace(p)
		if raw == "" {
			return nil
		}
		p = strings.Trim(raw, "/")
		if p == "" {
			return fmt.Errorf("PROTECTED_PATHS pattern %q protects nothing (use a path or a glob such as **)", raw)
		}
		if seen[p] {
			return nil
		}
		if err := validateGlob(p); err != nil {
			return fmt.Errorf("PROTECTED_PATHS pattern %q: %w", p, err)
		}
		seen[p] = true
		out = append(out, p)
		return nil
	}
	for _, p := range strings.Split(raw, ",") {
		if err := add(p); err != nil {
			return nil, err
		}
	}
	for _, p := range AlwaysProtectedPaths {
		if err := add(p); err != nil {
			return nil, err
		}
	}
	return out, nil
}
