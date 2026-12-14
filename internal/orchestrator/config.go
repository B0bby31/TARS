package orchestrator

import (
	"fmt"
	"strconv"
	"strings"
)

// Config holds runtime configuration for tars-orchestrator.
type Config struct {
	ListenAddr                 string
	OrchestratorNamespace      string
	OrchestratorURL            string
	SandboxNamespace           string
	SandboxWarmpool            string
	SandboxRouterURL           string
	SandboxMCPPort             int
	SandboxMCPPath             string
	SandboxWorkspaceDir        string
	BrainImage                 string
	BrainModel                 string
	BrainEffort                string
	BrainOutputFormat          string
	OAuthSecretName            string
	PolicyFile                 string
	TaskTimeoutSeconds         int
	SandboxReadyTimeoutSeconds int
	PollIntervalSeconds        float64
	SafetyTTLBufferSeconds     int
	BrainJobTTLSeconds         int
	BrainRunAsUser             int64
	BrainRunAsGroup            int64
	LogLevel                   string
	DatabaseURL                string
	APIToken                   string
	MaxConcurrentTasks         int
	MaxConcurrentOrchestrators int
	LogRetentionDays           int
}

// LoadConfig loads Config from getenv, applying defaults and range validation.
func LoadConfig(getenv func(string) string) (Config, error) {
	if getenv == nil {
		getenv = func(string) string { return "" }
	}

	cfg := Config{
		ListenAddr:                 envOrDefault(getenv, "LISTEN_ADDR", ":8080"),
		OrchestratorNamespace:      envOrDefault(getenv, "ORCHESTRATOR_NAMESPACE", "agent-orchestrator"),
		SandboxNamespace:           envOrDefault(getenv, "SANDBOX_NAMESPACE", "agent-sandboxes"),
		SandboxWarmpool:            envOrDefault(getenv, "SANDBOX_WARMPOOL", "agy-cluster-dev-pool"),
		SandboxRouterURL:           strings.TrimRight(envOrDefault(getenv, "SANDBOX_ROUTER_URL", "http://sandbox-router-svc.agent-sandbox-system.svc.cluster.local:8080"), "/"),
		SandboxMCPPort:             8000,
		SandboxMCPPath:             ensureLeadingSlash(envOrDefault(getenv, "SANDBOX_MCP_PATH", "/mcp")),
		SandboxWorkspaceDir:        envOrDefault(getenv, "SANDBOX_WORKSPACE_DIR", "/workspace/repo"),
		BrainImage:                 envOrDefault(getenv, "BRAIN_IMAGE", "ghcr.io/b0bby31/tars/agy-brain:latest"),
		BrainModel:                 strings.TrimSpace(getenv("BRAIN_MODEL")),
		BrainEffort:                strings.TrimSpace(getenv("BRAIN_EFFORT")),
		BrainOutputFormat:          strings.TrimSpace(getenv("BRAIN_OUTPUT_FORMAT")),
		OAuthSecretName:            envOrDefault(getenv, "OAUTH_SECRET_NAME", "agy-oauth-bundle"),
		PolicyFile:                 envOrDefault(getenv, "POLICY_FILE", "/app/policies/default.md"),
		TaskTimeoutSeconds:         900,
		SandboxReadyTimeoutSeconds: 180,
		PollIntervalSeconds:        3.0,
		SafetyTTLBufferSeconds:     300,
		BrainJobTTLSeconds:         3600,
		BrainRunAsUser:             65532,
		BrainRunAsGroup:            65532,
		LogLevel:                   strings.ToUpper(envOrDefault(getenv, "LOG_LEVEL", "INFO")),
		DatabaseURL:                strings.TrimSpace(getenv("DATABASE_URL")),
		APIToken:                   strings.TrimSpace(getenv("TARS_API_TOKEN")),
		MaxConcurrentTasks:         4,
		MaxConcurrentOrchestrators: 2,
		LogRetentionDays:           30,
	}
	cfg.OrchestratorURL = strings.TrimRight(
		envOrDefault(
			getenv,
			"ORCHESTRATOR_URL",
			fmt.Sprintf("http://tars-orchestrator.%s.svc.cluster.local:8080", cfg.OrchestratorNamespace),
		),
		"/",
	)

	var err error
	if cfg.SandboxMCPPort, err = parseIntRange(getenv, "SANDBOX_MCP_PORT", cfg.SandboxMCPPort, 1, 65535); err != nil {
		return Config{}, err
	}
	if cfg.TaskTimeoutSeconds, err = parseIntRange(getenv, "TASK_TIMEOUT_SECONDS", cfg.TaskTimeoutSeconds, 30, 7200); err != nil {
		return Config{}, err
	}
	if cfg.SandboxReadyTimeoutSeconds, err = parseIntRange(getenv, "SANDBOX_READY_TIMEOUT_SECONDS", cfg.SandboxReadyTimeoutSeconds, 10, 1800); err != nil {
		return Config{}, err
	}
	if cfg.SafetyTTLBufferSeconds, err = parseIntMin(getenv, "SAFETY_TTL_BUFFER_SECONDS", cfg.SafetyTTLBufferSeconds, 0); err != nil {
		return Config{}, err
	}
	if cfg.BrainJobTTLSeconds, err = parseIntMin(getenv, "BRAIN_JOB_TTL_SECONDS", cfg.BrainJobTTLSeconds, 60); err != nil {
		return Config{}, err
	}
	if cfg.BrainRunAsUser, err = parseInt64Min(getenv, "BRAIN_RUN_AS_USER", cfg.BrainRunAsUser, 1); err != nil {
		return Config{}, err
	}
	if cfg.BrainRunAsGroup, err = parseInt64Min(getenv, "BRAIN_RUN_AS_GROUP", cfg.BrainRunAsGroup, 1); err != nil {
		return Config{}, err
	}
	if cfg.MaxConcurrentTasks, err = parseIntRange(getenv, "MAX_CONCURRENT_TASKS", cfg.MaxConcurrentTasks, 1, 100); err != nil {
		return Config{}, err
	}
	if cfg.MaxConcurrentOrchestrators, err = parseIntRange(getenv, "MAX_CONCURRENT_ORCHESTRATORS", cfg.MaxConcurrentOrchestrators, 1, 50); err != nil {
		return Config{}, err
	}
	if cfg.LogRetentionDays, err = parseIntRange(getenv, "LOG_RETENTION_DAYS", cfg.LogRetentionDays, 1, 3650); err != nil {
		return Config{}, err
	}
	if raw := strings.TrimSpace(getenv("POLL_INTERVAL_SECONDS")); raw != "" {
		val, parseErr := strconv.ParseFloat(raw, 64)
		if parseErr != nil {
			return Config{}, fmt.Errorf("POLL_INTERVAL_SECONDS=%q is not a valid float: %w", raw, parseErr)
		}
		if val <= 0 {
			return Config{}, fmt.Errorf("POLL_INTERVAL_SECONDS=%v must be > 0", val)
		}
		cfg.PollIntervalSeconds = val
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

func parseIntMin(getenv func(string) string, key string, fallback, minVal int) (int, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback, nil
	}
	val, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s=%q is not a valid integer: %w", key, raw, err)
	}
	if val < minVal {
		return 0, fmt.Errorf("%s=%d must be >= %d", key, val, minVal)
	}
	return val, nil
}

func parseInt64Min(getenv func(string) string, key string, fallback, minVal int64) (int64, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback, nil
	}
	val, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s=%q is not a valid integer: %w", key, raw, err)
	}
	if val < minVal {
		return 0, fmt.Errorf("%s=%d must be >= %d", key, val, minVal)
	}
	return val, nil
}
