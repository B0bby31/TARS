// Command fake-agy is a deterministic stand-in for the agy CLI, installed as
// /usr/local/bin/agy in the agy-brain "e2e" image target. See package
// github.com/b0bby31/tars/internal/fakeagy for the script format.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/b0bby31/tars/internal/fakeagy"
)

func main() {
	// tars-brain-runner execs agy, so this process is PID 1 in the container.
	// PID 1 ignores SIGTERM unless a handler is installed; NotifyContext installs
	// one so Job deletion (cancel/timeout tests) stops the fake promptly.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	os.Exit(fakeagy.Main(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr))
}
