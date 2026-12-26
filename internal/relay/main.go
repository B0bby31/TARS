package relay

import (
	"context"
	"errors"
	"github.com/b0bby31/tars/internal/resulttool"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
)

// Main is the Brain's long-running process in a session sandbox: it
// attaches to the orchestrator and runs the harness given after "--".
//
//	TARS_ATTACH_URL         the orchestrator's attach endpoint
//	TARS_ATTACH_TOKEN_FILE  the credential, re-read at every dial; or
//	TARS_ATTACH_TOKEN       the credential itself
//	TARS_WORKSPACE_DIR      where the harness runs
//	TARS_RESULT_SOCKET      where the result tool hands in structured results
//	TARS_RELAY_TRACE        a file to log every ACP message to, for debugging
func Main(args []string) error {
	if len(args) > 0 && args[0] == "--" {
		args = args[1:]
	}
	if len(args) == 0 {
		return errors.New("usage: tars-brain-runner relay -- <harness command>")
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
	// The harness must not inherit the credential.
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "TARS_ATTACH_TOKEN=") {
			env = append(env, kv)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	r := &Runner{
		URL: url, Token: token, Harness: args, Dir: os.Getenv("TARS_WORKSPACE_DIR"), Env: env,
		ResultSocket: os.Getenv(resulttool.EnvSocket),
		Logger:       slog.New(slog.NewJSONHandler(os.Stderr, nil)),
	}
	if url := os.Getenv("TARS_HANDS_PREPARE_URL"); url != "" {
		r.Prepare = PrepareWith(url)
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
