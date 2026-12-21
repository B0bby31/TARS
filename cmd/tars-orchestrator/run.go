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
	"github.com/b0bby31/tars/internal/blob"
	"github.com/b0bby31/tars/internal/controlmcp"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/leader"
	"github.com/b0bby31/tars/internal/relay"
	"github.com/b0bby31/tars/internal/runtime/kube"
	"github.com/b0bby31/tars/internal/store/postgres"
	"github.com/b0bby31/tars/internal/viewtoken"
	"github.com/b0bby31/tars/pkg/api"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

// run serves the API until the process is told to stop.
func run() int {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: parseSlogLevel(os.Getenv("TARS_LOG_LEVEL"))}))
	slog.SetDefault(logger)
	token := os.Getenv("TARS_API_TOKEN")
	if token == "" {
		logger.Error("TARS_API_TOKEN must be set")
		return 1
	}
	addr := os.Getenv("TARS_LISTEN_ADDR")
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
		InterruptTTL:      time.Duration(limit("TARS_INTERRUPT_TTL_SECONDS")) * time.Second,
		RelayGrace:        time.Duration(limit("TARS_RELAY_GRACE_SECONDS")) * time.Second,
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
	var workspaceSecrets map[string]string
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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var leading func() bool
	if path := os.Getenv("TARS_WORKSPACES_FILE"); path != "" {
		workspaces, secrets, err := app.LoadWorkspaces(path, os.Getenv("TARS_INSECURE_WORKSPACES") == "true")
		if err != nil {
			logger.Error("read the workspaces file", "error", err)
			return 1
		}
		cfg.Workspaces, workspaceSecrets = workspaces, secrets
	}
	// TARS_RUNTIME=kubernetes runs every session in a sandbox of its own,
	// claimed from its profile's warm pool.
	if os.Getenv("TARS_RUNTIME") == "kubernetes" {
		if cfg.Local != nil {
			logger.Error("TARS_RUNTIME=kubernetes and TARS_HARNESS_COMMAND exclude each other")
			return 1
		}
		k, profiles, err := kubeRuntime(ctx, logger, workspaceSecrets)
		if err != nil {
			logger.Error("set up the Kubernetes runtime", "error", err)
			return 1
		}
		cfg.Kube, cfg.Profiles, agent = k, profiles, "kubernetes"
		// One replica at a time reaps, prunes and reconciles claims.
		leading = leader.Elect(ctx, k.Client, env("TARS_NAMESPACE", "agent-orchestrator"), identity(), logger)
		cfg.Engine.Leader = leading
		if cfg.Workspaces != nil {
			cfg.Workspaces.Unused = func(p api.Profile) bool { return !profiles.UsesWorkspace(p.Name) }
		}
		if internalAddr = os.Getenv("TARS_INTERNAL_ADDR"); internalAddr == "" {
			internalAddr = ":8081"
		}
	}
	// Where agents that delegate reach the control plane. In a cluster it
	// is the API's Service; here it defaults to this process.
	if cfg.ControlURL = os.Getenv("TARS_CONTROL_URL"); cfg.ControlURL == "" && cfg.Kube == nil {
		host, port, err := net.SplitHostPort(addr)
		if err == nil {
			if host == "" || host == "0.0.0.0" || host == "::" {
				host = "127.0.0.1"
			}
			cfg.ControlURL = "http://" + net.JoinHostPort(host, port) + controlmcp.Path
		}
	}
	blobs, err := artifactStore()
	if err != nil {
		logger.Error("configure the artifact store", "error", err)
		return 1
	}
	if blobs != nil {
		cfg.Blobs = blobs
		cfg.Engine.MaxArtifactBytes = int64(limit("TARS_ARTIFACT_MAX_BYTES"))
	}
	if cfg.Views, err = liveViews(); err != nil {
		logger.Error("configure live views", "error", err)
		return 1
	}
	a := app.New(cfg)
	a.Start()
	if cfg.Kube != nil {
		go cfg.Kube.Run(ctx, time.Minute, leading)
	}
	srv := &http.Server{Addr: addr, Handler: a.Handler, ReadHeaderTimeout: 10 * time.Second}
	failed := make(chan error, 2)
	var internal *http.Server
	if internalAddr != "" {
		// The internal port: relays attach here. It is never the API's port.
		internal = &http.Server{Addr: internalAddr, Handler: a.Internal, ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := internal.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				failed <- err
			}
		}()
	}
	go func() {
		logger.Info("tars-orchestrator serving", "addr", addr, "store", storeName, "agent", agent)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			failed <- err
		}
	}()
	code := 0
	select {
	case err := <-failed:
		logger.Error("server failed", "error", err)
		code = 1
	case <-ctx.Done():
	}
	// In this order: no relay is taken in any more; every session's worker
	// stores what it has and lets its relay go, to attach to a replica that
	// stays; then the API stops. Streams never end by themselves, so that
	// last step does not wait for them: clients reconnect elsewhere.
	if internal != nil {
		_ = internal.Close()
	}
	a.Close()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		_ = srv.Close()
	}
	return code
}

// artifactStore is the bucket artifacts go to, or nil when none is
// configured and the capability is off.
func artifactStore() (*blob.S3, error) {
	bucket := os.Getenv("TARS_ARTIFACT_S3_BUCKET")
	if bucket == "" {
		return nil, nil
	}
	s := &blob.S3{
		Endpoint: os.Getenv("TARS_ARTIFACT_S3_ENDPOINT"), PublicEndpoint: os.Getenv("TARS_ARTIFACT_S3_PUBLIC_ENDPOINT"),
		Bucket: bucket, Region: env("TARS_ARTIFACT_S3_REGION", "us-east-1"),
		AccessKeyID: os.Getenv("TARS_ARTIFACT_S3_ACCESS_KEY_ID"), SecretKey: os.Getenv("TARS_ARTIFACT_S3_SECRET_ACCESS_KEY"),
		// Stores other than Amazon's are addressed by path unless told otherwise.
		PathStyle: os.Getenv("TARS_ARTIFACT_S3_PATH_STYLE") != "false",
	}
	return s, s.Validate()
}

// liveViews is the key viewer tokens are signed with and the stream proxy
// that honours them, or nil when neither is configured and live views are
// off.
func liveViews() (*app.Views, error) {
	url, raw := os.Getenv("TARS_STREAM_URL"), []byte(os.Getenv("TARS_VIEWER_SIGNING_KEY"))
	if file := os.Getenv("TARS_VIEWER_SIGNING_KEY_FILE"); file != "" {
		var err error
		if raw, err = os.ReadFile(file); err != nil {
			return nil, err
		}
	}
	if url == "" && len(raw) == 0 {
		return nil, nil
	}
	if url == "" || len(raw) == 0 {
		return nil, errors.New("TARS_STREAM_URL and TARS_VIEWER_SIGNING_KEY (or _FILE) go together")
	}
	if !strings.HasPrefix(url, "wss://") && !strings.HasPrefix(url, "ws://") {
		return nil, errors.New("TARS_STREAM_URL must be a ws:// or wss:// address")
	}
	key, err := viewtoken.ParsePrivateKey(raw)
	if err != nil {
		return nil, err
	}
	ttl, _ := strconv.Atoi(os.Getenv("TARS_VIEW_TOKEN_TTL_SECONDS"))
	return &app.Views{Signer: viewtoken.NewSigner(key), StreamURL: url, TTL: time.Duration(max(ttl, 0)) * time.Second}, nil
}

// identity names this replica among the others.
func identity() string {
	if name := os.Getenv("POD_NAME"); name != "" {
		return name
	}
	host, _ := os.Hostname()
	return host + "-" + strconv.Itoa(os.Getpid())
}

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// kubeRuntime builds the Kubernetes runtime and the profile source it and
// the engine share.
func kubeRuntime(ctx context.Context, logger *slog.Logger, workspaceSecrets map[string]string) (*kube.Runtime, *kube.Profiles, error) {
	restConfig, err := loadKubeConfig()
	if err != nil {
		return nil, nil, err
	}
	client, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, nil, err
	}
	dyn, err := dynamic.NewForConfig(restConfig)
	if err != nil {
		return nil, nil, err
	}
	own := env("TARS_NAMESPACE", "agent-orchestrator")
	sandboxes := env("TARS_SANDBOX_NAMESPACE", "agent-sandboxes")
	profiles := kube.NewProfiles(dyn, own, sandboxes, 10*time.Minute)
	if err := profiles.Start(ctx, time.Minute); err != nil {
		return nil, nil, err
	}
	return &kube.Runtime{
		Client: client, Dynamic: dyn, Namespace: sandboxes, Sandboxes: profiles.Sandbox,
		WorkspaceSecrets: workspaceSecrets, SecretNamespace: own, Version: app.Version, Logger: logger,
	}, profiles, nil
}
