package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/b0bby31/tars/internal/resulttool"
	"github.com/b0bby31/tars/pkg/contract"
)

const (
	defaultHomeDir      = "/home/agy"
	defaultOAuthSeedDir = "/oauth-seed"
	defaultTaskCfgDir   = "/task-cfg"
	defaultSettingsFile = "/app/settings.json"
	defaultAgyBin       = "/usr/local/bin/agy"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: tars-brain-runner <seed-home|run|auth|relay|result-tool>")
		os.Exit(2)
	}

	var err error
	switch os.Args[1] {
	case "seed-home":
		err = runSeedHome()
	case "run":
		err = runAgyHeadless()
	case "auth":
		err = runAgyAuth()
	case "relay":
		err = runRelay(os.Args[2:])
	case "result-tool":
		err = resulttool.Main(context.Background())
	default:
		err = fmt.Errorf("unknown subcommand %q (expected seed-home, run, auth, relay or result-tool)", os.Args[1])
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "tars-brain-runner %s: %v\n", os.Args[1], err)
		os.Exit(1)
	}
}

func envOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func runSeedHome() error {
	return seedHome(seedConfig{
		HomeDir:       envOrDefault("HOME", defaultHomeDir),
		OAuthSeedDir:  envOrDefault("OAUTH_SEED_DIR", defaultOAuthSeedDir),
		TaskCfgDir:    envOrDefault("TASK_CFG_DIR", defaultTaskCfgDir),
		TaskSecretDir: envOrDefault("TASK_SECRET_DIR", contract.TaskSecretDir),
		SkillPacksDir: envOrDefault("SKILL_PACKS_DIR", contract.SkillPacksDir),
		SettingsFile:  envOrDefault("BRAIN_SETTINGS_FILE", defaultSettingsFile),
	})
}

// buildAgyArgs builds the agy argv. When outputSchemaPath is set (the task's
// profile declares an outputSchema), agy is asked for schema-conforming JSON
// output and AGY_OUTPUT_FORMAT is ignored.
func buildAgyArgs(agyBin, settingsFile, outputSchemaPath string, getenv func(string) string) ([]string, error) {
	prompt := getenv("TASK_PROMPT")
	if strings.TrimSpace(prompt) == "" {
		return nil, errors.New("TASK_PROMPT must be set and non-empty")
	}

	args := []string{
		agyBin,
		"-p", prompt,
		"--settings", settingsFile,
		"--disable-slash-commands",
	}

	optionalFlags := []struct {
		envKey string
		flag   string
	}{
		{"AGY_MODEL", "--model"},
		{"AGY_EFFORT", "--effort"},
		{"AGY_OUTPUT_FORMAT", "--output-format"},
		{"AGY_PRINT_TIMEOUT", "--print-timeout"},
		{"AGY_LOG_FILE", "--log-file"},
	}

	for _, opt := range optionalFlags {
		if outputSchemaPath != "" && opt.flag == "--output-format" {
			continue
		}
		if val := strings.TrimSpace(getenv(opt.envKey)); val != "" {
			args = append(args, opt.flag, val)
		}
	}
	if outputSchemaPath != "" {
		args = append(args, "--output-format", "json", "--json-schema", outputSchemaPath)
	}

	return args, nil
}

func runAgyHeadless() error {
	agyBin := envOrDefault("BRAIN_AGY_BIN", defaultAgyBin)
	homeDir := envOrDefault("HOME", defaultHomeDir)
	taskCfgDir := envOrDefault("TASK_CFG_DIR", defaultTaskCfgDir)

	// Prefer the settings seed-home rendered from capabilities.json; fall back to
	// the image's base settings when seed-home did not run.
	settingsFile := seededSettingsPath(homeDir)
	if _, err := os.Stat(settingsFile); errors.Is(err, os.ErrNotExist) {
		settingsFile = envOrDefault("BRAIN_SETTINGS_FILE", defaultSettingsFile)
	} else if err != nil {
		// Fail closed: never fall back to the looser base settings because the
		// task's rendered settings could not be read.
		return fmt.Errorf("stat %s: %w", settingsFile, err)
	}

	outputSchemaPath := filepath.Join(taskCfgDir, contract.OutputSchemaFile)
	if _, err := os.Stat(outputSchemaPath); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("stat %s: %w", outputSchemaPath, err)
		}
		outputSchemaPath = ""
	}

	argv, err := buildAgyArgs(agyBin, settingsFile, outputSchemaPath, os.Getenv)
	if err != nil {
		return err
	}

	if err := redirectStdinToDevNull(); err != nil {
		return err
	}

	return execBinary(agyBin, argv, os.Environ())
}

func runAgyAuth() error {
	homeDir := envOrDefault("HOME", defaultHomeDir)
	if err := os.MkdirAll(homeDir, 0o700); err != nil {
		return fmt.Errorf("create %s: %w", homeDir, err)
	}

	uploadMode := strings.ToLower(strings.TrimSpace(envOrDefault("OAUTH_UPLOAD_TO_K8S", "auto")))
	switch uploadMode {
	case "auto", "true", "false":
	default:
		return fmt.Errorf("invalid OAUTH_UPLOAD_TO_K8S=%q (expected auto, true, or false)", uploadMode)
	}

	var (
		k8sCfg     *k8sClientConfig
		httpClient *http.Client
		secretName = envOrDefault("OAUTH_SECRET_NAME", defaultOAuthSecretName)
		secretNS   string
	)

	if uploadMode != "false" {
		var found bool
		var err error
		k8sCfg, found, err = loadK8sClientConfig(os.Getenv, defaultServiceAccountDir)
		if err != nil {
			return fmt.Errorf("load kubernetes config: %w", err)
		}
		if !found {
			if uploadMode == "true" {
				return errors.New("OAUTH_UPLOAD_TO_K8S=true but no in-cluster ServiceAccount or KUBE_API_SERVER/KUBE_BEARER_TOKEN was found")
			}
			k8sCfg = nil
		} else {
			httpClient, err = buildHTTPClient(k8sCfg)
			if err != nil {
				return fmt.Errorf("configure kubernetes HTTP client: %w", err)
			}
			secretNS = envOrDefault("OAUTH_SECRET_NAMESPACE", k8sCfg.DefaultNamespace)
		}
	}

	agyBin := envOrDefault("BRAIN_AGY_BIN", defaultAgyBin)
	cmd := exec.Command(agyBin)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	// Keep brain-runner alive on Ctrl+C while interactive agy handles SIGINT and exits.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt)
	defer signal.Stop(sigCh)

	if err := cmd.Run(); err != nil {
		return fmt.Errorf("interactive agy exited with error: %w", err)
	}

	if k8sCfg == nil {
		fmt.Fprintf(os.Stderr, "tars-brain-runner auth: Kubernetes upload skipped; OAuth files remain in %s\n", homeDir)
		return nil
	}

	tarGz, err := packOAuthTarGz(homeDir)
	if err != nil {
		return fmt.Errorf("pack OAuth files from %s: %w", homeDir, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := upsertOAuthSecret(ctx, httpClient, k8sCfg.APIServer, k8sCfg.BearerToken, secretNS, secretName, tarGz); err != nil {
		return fmt.Errorf("upload OAuth bundle to Kubernetes Secret: %w", err)
	}

	fmt.Fprintf(os.Stderr, "tars-brain-runner auth: stored OAuth bundle in Kubernetes Secret %s/%s\n", secretNS, secretName)
	return nil
}
