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
}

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
