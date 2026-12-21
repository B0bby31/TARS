package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/relay"
	"github.com/b0bby31/tars/internal/store/postgres"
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

	days := func(name string, def int) time.Duration {
		if n, err := strconv.Atoi(os.Getenv(name)); err == nil && n >= 0 {
			return time.Duration(n) * 24 * time.Hour
		}
		return time.Duration(def) * 24 * time.Hour
	}
	cfg := app.Config{Token: token, Logger: logger, Engine: engine.Config{
		MaxActiveSessions: limit("TARS_MAX_ACTIVE_SESSIONS"),
		MaxQueuedSessions: limit("TARS_MAX_QUEUED_SESSIONS"),
		NoAdmission:       os.Getenv("TARS_ADMISSION") == "off",
		EventRetention:    days("TARS_EVENT_RETENTION_DAYS", 30),
		SessionRetention:  days("TARS_SESSION_RETENTION_DAYS", 90),
		FleetRetention:    6 * time.Hour,
	}}
	storeName := "memory"
	if url := os.Getenv("DATABASE_URL"); url != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		st, err := postgres.Open(ctx, url, postgres.Options{Logger: logger})
		cancel()
		if err != nil {
			logger.Error("open the PostgreSQL store", "error", err)
			return 1
		}
		cfg.Store, storeName = st, "postgres"
	}
	// With a harness command, every session's agent is a relay and that
	// harness, run as local processes with no isolation. Without one, agents
	// are scripted fakes inside this process.
	agent, internalAddr := "scripted", ""
	if harness := strings.Fields(os.Getenv("TARS_HARNESS_COMMAND")); len(harness) > 0 {
		runner := strings.Fields(os.Getenv("TARS_RUNNER_COMMAND"))
		if len(runner) == 0 {
			runner = []string{"tars-brain-runner", "relay"}
		}
		internalAddr = os.Getenv("TARS_INTERNAL_ADDR")
		if internalAddr == "" {
			internalAddr = "127.0.0.1:8081"
		}
		host, port, err := net.SplitHostPort(internalAddr)
		if err != nil {
			logger.Error("TARS_INTERNAL_ADDR is not host:port", "error", err)
			return 1
		}
		if host == "" || host == "0.0.0.0" || host == "::" {
			host = "127.0.0.1"
		}
		root := os.Getenv("TARS_AGENT_ROOT")
		if root == "" {
			root = filepath.Join(os.TempDir(), "tars-agents")
		}
		cfg.Local = &app.LocalAgents{
			Runner: runner, Harness: harness, Root: root, ResultTool: []string{runner[0], "result-tool"},
			AttachURL: "ws://" + net.JoinHostPort(host, port) + relay.AttachPath,
		}
		agent = harness[0]
	}
	a := app.New(cfg)
	a.Start()
	defer a.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	srv := &http.Server{Addr: addr, Handler: a.Handler, ReadHeaderTimeout: 10 * time.Second}
	failed := make(chan error, 2)
	if internalAddr != "" {
		// The internal port: relays attach here. It is never the API's port.
		internal := &http.Server{Addr: internalAddr, Handler: a.Internal, ReadHeaderTimeout: 10 * time.Second}
		defer internal.Close()
		go func() {
			if err := internal.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				failed <- err
			}
		}()
	}
	go func() {
		logger.Info("tars-orchestrator serving the session API", "addr", addr, "store", storeName, "agent", agent)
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
