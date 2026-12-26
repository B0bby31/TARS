package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/b0bby31/tars/internal/orchestrator"
	store "github.com/b0bby31/tars/internal/taskstore"
)

func main() {
	if os.Getenv("TARS_MODE") == "sessions" {
		os.Exit(runSessions())
	}
	cfg, err := orchestrator.LoadConfig(os.Getenv)
	if err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("invalid tars-orchestrator configuration", "error", err)
		os.Exit(1)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: parseSlogLevel(cfg.LogLevel),
	}))
	slog.SetDefault(logger)

	if cfg.DatabaseURL == "" {
		logger.Error("DATABASE_URL must be set")
		os.Exit(1)
	}
	if cfg.APIToken == "" {
		logger.Error("TARS_API_TOKEN must be set")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	startupCtx, cancelStartup := context.WithTimeout(ctx, 30*time.Second)
	pgStore, err := store.NewPostgresStore(startupCtx, cfg.DatabaseURL)
	cancelStartup()
	if err != nil {
		logger.Error("initialize postgresql store failed", "error", err)
		os.Exit(1)
	}
	defer pgStore.Close()

	restConfig, err := loadKubeConfig()
	if err != nil {
		logger.Error("load kubernetes config failed", "error", err)
		os.Exit(1)
	}

	kubeClient, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		logger.Error("create kubernetes client failed", "error", err)
		os.Exit(1)
	}

	handsProvider, err := orchestrator.NewAgentSandboxProvider(restConfig, cfg.SandboxRouterURL, cfg.SandboxMCPPort)
	if err != nil {
		logger.Error("create hands provider failed", "error", err)
		os.Exit(1)
	}

	dynamicClient, err := dynamic.NewForConfig(restConfig)
	if err != nil {
		logger.Error("create dynamic kubernetes client failed", "error", err)
		os.Exit(1)
	}
	// AgentProfile/SkillPack CRs are watched live: applying or editing a profile
	// takes effect without restarting the orchestrator.
	profiles := orchestrator.NewInformerProfileSource(dynamicClient, cfg.OrchestratorNamespace, 10*time.Minute)
	profiles.Start(ctx)

	engine := orchestrator.NewEngine(cfg, pgStore, kubeClient, handsProvider, orchestrator.WithProfileSource(profiles))
	engineDone := make(chan struct{})
	go func() {
		defer close(engineDone)
		engine.Start(ctx)
	}()

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           orchestrator.NewServer(cfg, engine, pgStore, engine.Metrics(), orchestrator.WithProfileLister(engine)),
		ReadHeaderTimeout: 10 * time.Second,
	}
	srv.RegisterOnShutdown(engine.ShutdownStreams)

	errCh := make(chan error, 1)
	go func() {
		logger.Info("tars-orchestrator starting", "addr", cfg.ListenAddr, "namespace", cfg.OrchestratorNamespace)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("tars-orchestrator server failed", "error", err)
			stop()
			<-engineDone
			os.Exit(1)
		}
	case <-ctx.Done():
		logger.Info("tars-orchestrator shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Error("tars-orchestrator shutdown failed", "error", err)
			<-engineDone
			os.Exit(1)
		}
		<-engineDone
	}
}

func loadKubeConfig() (*rest.Config, error) {
	cfg, err := rest.InClusterConfig()
	if err == nil {
		return cfg, nil
	}
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, &clientcmd.ConfigOverrides{}).ClientConfig()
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
