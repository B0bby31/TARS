package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/b0bby31/tars/internal/hands"
)

func main() {
	cfg, err := hands.LoadConfig(os.Getenv)
	if err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("invalid tars-hands configuration", "error", err)
		os.Exit(1)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: parseSlogLevel(cfg.LogLevel),
	}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var prepare http.Handler
	if cfg.Prepare {
		// A session sandbox: the workspace starts empty and the Brain,
		// another user of the same group, has to read what is written.
		setUmask(0o002)
		home, _ := os.UserHomeDir()
		prepare = &hands.Preparer{
			Config: cfg, Home: home, Setenv: os.Setenv, Insecure: os.Getenv("HANDS_INSECURE_REPOSITORIES") == "true",
			TokenURL: os.Getenv("TARS_WORKSPACE_TOKEN_URL"), TokenFile: os.Getenv("TARS_WORKSPACE_TOKEN_FILE"),
		}
		cfg.RepoURL = "" // nothing is cloned before the session is known
	}
	if err := hands.BootstrapWorkspace(ctx, cfg, os.Getenv, nil); err != nil {
		logger.Error("workspace bootstrap failed", "error", err)
		os.Exit(1)
	}

	tools, err := hands.NewTools(cfg)
	if err != nil {
		logger.Error("initialize workspace tools failed", "error", err)
		os.Exit(1)
	}

	// With a view port, the sandbox can be watched: its terminal, and its
	// screen where there is a desktop. The stream proxy is the only way in.
	if port := os.Getenv("HANDS_VIEW_PORT"); port != "" {
		views := &hands.Views{Terminal: hands.NewTerminal()}
		tools.Terminal = views.Terminal
		if os.Getenv("HANDS_DESKTOP") == "true" {
			desktop := hands.Desktop{
				Display: ":1", Geometry: envOr("HANDS_DESKTOP_GEOMETRY", "1280x800"), Port: 5900,
				Session: envOr("HANDS_DESKTOP_SESSION", "openbox"), Logger: logger,
			}
			if _, _, err := desktop.Size(); err != nil {
				logger.Error("invalid desktop configuration", "error", err)
				os.Exit(1)
			}
			// What the agent starts with run_command shows on the screen.
			os.Setenv("DISPLAY", desktop.Display)
			desktop.Run(ctx)
			views.VNC = desktop.Addr()
		}
		go func() {
			if err := hands.ServeViews(ctx, net.JoinHostPort("0.0.0.0", port), views); err != nil {
				logger.Error("serve views", "error", err)
				stop()
			}
		}()
	}

	// With an artifact endpoint, files can be kept beyond the sandbox.
	if url := os.Getenv("TARS_ARTIFACT_URL"); url != "" {
		tools.Artifacts = &hands.Publisher{URL: url, TokenFile: os.Getenv("TARS_WORKSPACE_TOKEN_FILE")}
	}

	addr := net.JoinHostPort(cfg.MCPHost, strconv.Itoa(cfg.MCPPort))
	srv := &http.Server{
		Addr:              addr,
		Handler:           hands.NewHTTPHandlerWith(cfg, tools, prepare),
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("tars-hands starting", "addr", addr, "mcp_path", cfg.MCPPath,
			"read_only", cfg.ReadOnly, "protected_paths", cfg.ProtectedPaths)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("tars-hands server failed", "error", err)
			os.Exit(1)
		}
	case <-ctx.Done():
		logger.Info("tars-hands shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Error("tars-hands shutdown failed", "error", err)
			os.Exit(1)
		}
	}
}

func parseSlogLevel(level string) slog.Level {
	switch strings.ToUpper(strings.TrimSpace(level)) {
	case "DEBUG":
		return slog.LevelDebug
	case "WARN", "WARNING":
		return slog.LevelWarn
	case "ERROR":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}
