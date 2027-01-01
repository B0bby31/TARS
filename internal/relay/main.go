package relay

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/b0bby31/tars/internal/harness"
	"github.com/b0bby31/tars/internal/resulttool"
)

// Main is the Brain's long-running process in a session sandbox: it
// attaches to the orchestrator and either runs the fixed harness command
// given after "--", or (with no command) selects and stages the harness at
// runtime from the orchestrator's internal endpoints.
//
//	TARS_ATTACH_URL              the orchestrator's attach endpoint
//	TARS_ATTACH_TOKEN_FILE       the credential, re-read at every dial; or
//	TARS_ATTACH_TOKEN            the credential itself
//	TARS_HARNESS_CREDENTIAL_URL  on-claim credential endpoint (runtime mode)
//	TARS_SESSION_BUNDLE_URL      on-claim session bundle endpoint (runtime mode)
//	TARS_STATE_DIR               optional neutral hibernation state mount
//	TARS_WORKSPACE_DIR           where the harness runs
//	TARS_RESULT_SOCKET           where the result tool hands in structured results
//	TARS_RELAY_TRACE             a file to log every ACP message to, for debugging
//	BRAIN_SETTINGS_FILE          base agy settings.json (default /app/settings.json)
//	BRAIN_AGY_BIN                path to agy binary (default /usr/local/bin/agy)
//	BRAIN_CLAUDE_BIN             path to claude-agent-acp binary
func Main(args []string) error {
	if len(args) > 0 && args[0] == "--" {
		args = args[1:]
	}
	url := os.Getenv("TARS_ATTACH_URL")
	if url == "" {
		return errors.New("TARS_ATTACH_URL must be set")
	}
	token := func() (string, error) {
		if path := os.Getenv("TARS_ATTACH_TOKEN_FILE"); path != "" {
			raw, err := os.ReadFile(path)
			return strings.TrimSpace(string(raw)), err
		}
		if t := os.Getenv("TARS_ATTACH_TOKEN"); t != "" {
			return t, nil
		}
		return "", errors.New("TARS_ATTACH_TOKEN_FILE or TARS_ATTACH_TOKEN must be set")
	}
	baseEnv := harness.SanitizeEnv(os.Environ(), nil)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	r := &Runner{
		URL:          url,
		Token:        token,
		Dir:          os.Getenv("TARS_WORKSPACE_DIR"),
		Env:          baseEnv,
		ResultSocket: os.Getenv(resulttool.EnvSocket),
		Logger:       slog.New(slog.NewJSONHandler(os.Stderr, nil)),
	}
	if len(args) > 0 {
		r.Harness = args
	} else {
		home := os.Getenv("HOME")
		if home == "" {
			home = "/home/brain"
		}
		r.Resolve = ResolveWith(ResolveConfig{
			CredentialURL: os.Getenv("TARS_HARNESS_CREDENTIAL_URL"),
			BundleURL:     os.Getenv("TARS_SESSION_BUNDLE_URL"),
			Token:         token,
			Stage: harness.StageConfig{
				HomeDir:          home,
				StateDir:         os.Getenv("TARS_STATE_DIR"),
				BaseSettingsFile: os.Getenv("BRAIN_SETTINGS_FILE"),
				ClaudeBin:        os.Getenv("BRAIN_CLAUDE_BIN"),
				AgyBin:           os.Getenv("BRAIN_AGY_BIN"),
				BaseEnv:          baseEnv,
			},
		})
	}
	if prepURL := os.Getenv("TARS_HANDS_PREPARE_URL"); prepURL != "" {
		r.Prepare = PrepareWith(prepURL)
	}
	if path := os.Getenv("TARS_RELAY_TRACE"); path != "" {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		defer f.Close()
		r.Trace = f
	}
	err := r.Run(ctx)
	if ctx.Err() != nil {
		return nil // asked to stop
	}
	return err
}
