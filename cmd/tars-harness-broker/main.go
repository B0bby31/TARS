// Command tars-harness-broker serves internal authentication, two-step
// headless OAuth login, and dynamic ACP model discovery for supported harnesses.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/b0bby31/tars/internal/broker"
	"github.com/b0bby31/tars/internal/harness"
)

const (
	defaultListenAddr       = ":8083"
	defaultClaudeCLI        = "/usr/local/bin/claude"
	defaultLoginTTLSeconds  = 600
	defaultShutdownTimeout  = 15 * time.Second
	defaultReadHeaderTimout = 10 * time.Second
)

type config struct {
	ListenAddr   string
	Token        string
	LogLevel     slog.Level
	SettingsFile string
	AgyBin       string
	ClaudeBin    string
	ClaudeCLI    string
	LoginTTL     time.Duration
}

func loadConfig(getenv func(string) string) (config, error) {
	token := strings.TrimSpace(getenv("TARS_BROKER_TOKEN"))
	if token == "" {
		return config{}, errors.New("TARS_BROKER_TOKEN is required")
	}
	listenAddr := strings.TrimSpace(getenv("TARS_BROKER_LISTEN_ADDR"))
	if listenAddr == "" {
		listenAddr = defaultListenAddr
	}
	level, err := parseLogLevel(getenv("TARS_LOG_LEVEL"))
	if err != nil {
		return config{}, err
	}
	settingsFile := strings.TrimSpace(getenv("BRAIN_SETTINGS_FILE"))
	if settingsFile == "" {
		settingsFile = harness.DefaultSettingsFile
	}
	agyBin := strings.TrimSpace(getenv("BRAIN_AGY_BIN"))
	if agyBin == "" {
		agyBin = harness.DefaultAgyBin
	}
	claudeBin := strings.TrimSpace(getenv("BRAIN_CLAUDE_BIN"))
	if claudeBin == "" {
		claudeBin = harness.DefaultClaudeBin
	}
	claudeCLI := strings.TrimSpace(getenv("CLAUDE_CODE_EXECUTABLE"))
	if claudeCLI == "" {
		claudeCLI = defaultClaudeCLI
	}
	ttlSecs := defaultLoginTTLSeconds
	if raw := strings.TrimSpace(getenv("TARS_BROKER_LOGIN_TTL_SECONDS")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			return config{}, fmt.Errorf("TARS_BROKER_LOGIN_TTL_SECONDS must be a positive integer, got %q", raw)
		}
		ttlSecs = n
	}
	return config{
		ListenAddr:   listenAddr,
		Token:        token,
		LogLevel:     level,
		SettingsFile: settingsFile,
		AgyBin:       agyBin,
		ClaudeBin:    claudeBin,
		ClaudeCLI:    claudeCLI,
		LoginTTL:     time.Duration(ttlSecs) * time.Second,
	}, nil
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("invalid TARS_LOG_LEVEL %q", raw)
	}
}

func newBrokerServer(cfg config, logger *slog.Logger) (*broker.Server, error) {
	baseEnv := os.Environ()
	oauth := &broker.OAuthManager{
		TTL: cfg.LoginTTL,
		Drivers: map[string]broker.OAuthDriver{
			harness.NameClaude: broker.DefaultClaudeOAuthDriver(cfg.ClaudeCLI, baseEnv),
			harness.NameAgy:    broker.DefaultAgyOAuthDriver(cfg.AgyBin, baseEnv),
		},
	}
	return broker.NewServer(broker.ServerConfig{
		Token: cfg.Token,
		Probe: broker.ProbeConfig{
			BaseSettingsFile: cfg.SettingsFile,
			ClaudeBin:        cfg.ClaudeBin,
			AgyBin:           cfg.AgyBin,
			BaseEnv:          baseEnv,
		},
		OAuth:  oauth,
		Logger: logger,
	})
}

func main() {
	cfg, err := loadConfig(os.Getenv)
	if err != nil {
		fmt.Fprintf(os.Stderr, "tars-harness-broker: %v\n", err)
		os.Exit(1)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.LogLevel}))
	brokerSrv, err := newBrokerServer(cfg, logger)
	if err != nil {
		logger.Error("failed to initialize broker server", "err", err)
		os.Exit(1)
	}
	defer brokerSrv.Close()

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           brokerSrv,
		ReadHeaderTimeout: defaultReadHeaderTimout,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("tars-harness-broker listening", "addr", cfg.ListenAddr, "harnesses", harness.SupportedNames())
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("http server failed", "err", err)
			brokerSrv.Close()
			os.Exit(1)
		}
	case <-ctx.Done():
		logger.Info("shutting down tars-harness-broker")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
		defer cancel()
		if err := httpSrv.Shutdown(shutdownCtx); err != nil {
			logger.Error("graceful shutdown failed", "err", err)
		}
		brokerSrv.Close()
	}
}
