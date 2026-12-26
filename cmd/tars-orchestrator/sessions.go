package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/engine"
)

// runSessions serves the session API of the rebuild. Until the cutover it is
// selected with TARS_MODE=sessions and runs beside the task API.
func runSessions() int {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: parseSlogLevel(os.Getenv("LOG_LEVEL"))}))
	slog.SetDefault(logger)
	token := os.Getenv("TARS_API_TOKEN")
	if token == "" {
		logger.Error("TARS_API_TOKEN must be set")
		return 1
	}
	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	limit := func(name string) int {
		n, _ := strconv.Atoi(os.Getenv(name))
		return max(n, 0)
	}

	a := app.New(app.Config{Token: token, Logger: logger, Engine: engine.Config{
		MaxActiveSessions: limit("TARS_MAX_ACTIVE_SESSIONS"),
		MaxQueuedSessions: limit("TARS_MAX_QUEUED_SESSIONS"),
	}})
	a.Start()
	defer a.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	srv := &http.Server{Addr: addr, Handler: a.Handler, ReadHeaderTimeout: 10 * time.Second}
	failed := make(chan error, 1)
	go func() {
		logger.Info("tars-orchestrator serving the session API", "addr", addr, "store", "memory", "agent", "scripted")
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			failed <- err
		}
	}()
	select {
	case err := <-failed:
		logger.Error("server failed", "error", err)
		return 1
	case <-ctx.Done():
	}
	// Streams never end by themselves, so shutdown does not wait for them.
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		_ = srv.Close()
	}
	return 0
}
