// Command tars-fake-harness is a scripted Agent Client Protocol agent on
// stdin and stdout, standing in for a real harness in tests.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/b0bby31/tars/internal/fakeharness"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := fakeharness.Run(ctx, fakeharness.Options{
		In:             os.Stdin,
		Out:            os.Stdout,
		Log:            os.Stderr,
		ExpectCwd:      os.Getenv("FAKE_HARNESS_EXPECT_CWD"),
		ExpectLocalMCP: os.Getenv("FAKE_HARNESS_EXPECT_LOCAL_MCP"),
		StateDir:       stateDir(),
	})
	if err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, "tars-fake-harness:", err)
		os.Exit(1)
	}
}

// stateDir is where sessions are kept for session/load: where the harness
// is told to, or else where the local runtime keeps a session's state.
func stateDir() string {
	if dir := os.Getenv("FAKE_HARNESS_STATE_DIR"); dir != "" {
		return dir
	}
	return os.Getenv("TARS_HARNESS_STATE_DIR")
}
