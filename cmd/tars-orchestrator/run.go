package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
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
	"github.com/b0bby31/tars/internal/broker"
	"github.com/b0bby31/tars/internal/controlmcp"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/harnesscreds"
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
	// A setting that does not parse stops the start: read as its default,
	// a mistyped limit would be no limit.
	var invalid []error
	count := func(name string, def, most int64) int64 {
		n, err := number(os.Getenv, name, def, most)
		if err != nil {
			invalid = append(invalid, err)
		}
		return n
	}
	seconds := func(name string) time.Duration { return time.Duration(count(name, 0, maxSeconds)) * time.Second }
	days := func(name string, def int64) time.Duration {
		return time.Duration(count(name, def, maxDays)) * 24 * time.Hour
	}
	cfg := app.Config{Token: token, Logger: logger, Engine: engine.Config{
		DefaultHarness:    strings.TrimSpace(os.Getenv("TARS_DEFAULT_HARNESS")),
		MaxActiveSessions: int(count("TARS_MAX_ACTIVE_SESSIONS", 0, math.MaxInt32)),
		MaxQueuedSessions: int(count("TARS_MAX_QUEUED_SESSIONS", 0, math.MaxInt32)),
		NoAdmission:       os.Getenv("TARS_ADMISSION") == "off",
		EventRetention:    days("TARS_EVENT_RETENTION_DAYS", 30),
		SessionRetention:  days("TARS_SESSION_RETENTION_DAYS", 90),
		FleetRetention:    6 * time.Hour,
		InterruptTTL:      seconds("TARS_INTERRUPT_TTL_SECONDS"),
		RelayGrace:        seconds("TARS_RELAY_GRACE_SECONDS"),
		MaxArtifactBytes:  count("TARS_ARTIFACT_MAX_BYTES", 0, math.MaxInt64),
	}}
	brokerURL := strings.TrimSpace(os.Getenv("TARS_HARNESS_BROKER_URL"))
	brokerToken := strings.TrimSpace(os.Getenv("TARS_HARNESS_BROKER_TOKEN"))
	modelRefresh := time.Duration(count("TARS_MODEL_REFRESH_INTERVAL_SECONDS", 3600, maxSeconds)) * time.Second
	if brokerURL != "" && brokerToken == "" {
		invalid = append(invalid, errors.New("TARS_HARNESS_BROKER_URL requires TARS_HARNESS_BROKER_TOKEN"))
	}
	// How long a replica told to stop goes on serving, answering its
	// readiness probe with no, before it closes anything: the time it takes
	// the cluster to stop sending it requests.
	shutdownDelay := seconds("TARS_SHUTDOWN_DELAY_SECONDS")
	runtime := os.Getenv("TARS_RUNTIME")
	if runtime != "" && runtime != "kubernetes" {
		invalid = append(invalid, fmt.Errorf("TARS_RUNTIME must be kubernetes or unset, not %q", runtime))
	}
	// Replicas share their state through PostgreSQL; each with a store in
	// its own memory would be a deployment of its own.
	if runtime == "kubernetes" && os.Getenv("DATABASE_URL") == "" {
		invalid = append(invalid, errors.New("TARS_RUNTIME=kubernetes needs DATABASE_URL"))
	}
	if err := errors.Join(invalid...); err != nil {
		logger.Error("the configuration is not usable", "error", err)
		return 1
	}
	storeName := "memory"
	if url := os.Getenv("DATABASE_URL"); url != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		st, err := postgres.Open(ctx, url, postgres.Options{Logger: logger, Now: cfg.Engine.Now})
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
	// Closed once the lease, if held, is given up. Nil without an election.
	var released <-chan struct{}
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
	if runtime == "kubernetes" {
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
		leading, released = leader.Start(ctx, k.Client, env("TARS_NAMESPACE", "agent-orchestrator"), identity(), logger, leader.Default)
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
	}
	if cfg.Views, err = liveViews(); err != nil {
		logger.Error("configure live views", "error", err)
		return 1
	}
	if brokerURL != "" {
		var creds harnesscreds.Store = harnesscreds.NewMemory()
		if cfg.Kube != nil {
			creds = harnesscreds.NewKube(cfg.Kube.Client, env("TARS_NAMESPACE", "agent-orchestrator"))
		}
		cfg.Harnesses = &app.Harnesses{
			Broker:          broker.NewClient(brokerURL, brokerToken, nil),
			Creds:           creds,
			RefreshInterval: modelRefresh,
		}
	}
	a := app.New(cfg)
	a.Start()
	if cfg.Kube != nil {
		go cfg.Kube.Run(ctx, time.Minute, leading)
	}
	// Requests run under a context that ends when the API is shut down, so
	// that streams, which never end by themselves, do.
	streams, endStreams := context.WithCancel(context.Background())
	defer endStreams()
	srv := &http.Server{
		Addr: addr, Handler: a.Handler, ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return streams },
	}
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
		code, shutdownDelay = 1, 0
	case <-ctx.Done():
	}
	shutDown(a, srv, internal, endStreams, shutdownDelay)
	if released != nil {
		// Leaving before the lease is given up makes the others wait for
		// it to run out. A server that failed has yet to end the election.
		stop()
		select {
		case <-released:
		case <-time.After(5 * time.Second):
			logger.Warn("left without giving up the leader lease")
		}
	}
	return code
}

// How long each listener gets to finish the requests it has.
const drainTimeout = 5 * time.Second

// shutDown ends a replica without failing a request it could have served.
// In this order: the replica says it is not ready and serves on for delay;
// no relay is taken in any more, and requests on the internal port finish;
// every session's worker stores what it has and lets its relay go, to
// attach to a replica that stays; the API finishes its requests and ends
// its streams, whose clients reconnect elsewhere; and only then, with
// nothing left to use it, the store is closed.
func shutDown(a *app.App, srv, internal *http.Server, endStreams func(), delay time.Duration) {
	a.Drain()
	time.Sleep(delay)
	stop := func(s *http.Server) {
		ctx, cancel := context.WithTimeout(context.Background(), drainTimeout)
		defer cancel()
		if err := s.Shutdown(ctx); err != nil {
			_ = s.Close()
		}
	}
	if internal != nil {
		// Attached relays are not requests it waits for: the engine lets
		// them go next.
		stop(internal)
	}
	a.Stop()
	// Requests under way get a moment before the context they share ends.
	ending := time.AfterFunc(time.Second, endStreams)
	stop(srv)
	ending.Stop()
	endStreams()
	a.Close()
}

// The most a setting in seconds or days may be and still be a time.Duration.
const (
	maxSeconds = int64(math.MaxInt64 / int64(time.Second))
	maxDays    = int64(math.MaxInt64 / int64(24*time.Hour))
)

// number reads a setting that is a whole number from 0 to most. Unset or
// empty, it is def.
func number(getenv func(string) string, name string, def, most int64) (int64, error) {
	raw := strings.TrimSpace(getenv(name))
	if raw == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 || n > most {
		return 0, fmt.Errorf("%s must be a whole number from 0 to %d, not %q", name, most, raw)
	}
	return n, nil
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
	ttl, err := number(os.Getenv, "TARS_VIEW_TOKEN_TTL_SECONDS", 0, maxSeconds)
	if err != nil {
		return nil, err
	}
	return &app.Views{Signer: viewtoken.NewSigner(key), StreamURL: url, TTL: time.Duration(ttl) * time.Second}, nil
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
	// Every relay that waits for a session asks about its pod and the
	// claims every few seconds; client-go's default of five requests a
	// second would queue them behind each other.
	restConfig.QPS, restConfig.Burst = 50, 100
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
		ServiceAccount:   env("TARS_SANDBOX_SERVICE_ACCOUNT", kube.DefaultServiceAccount),
		WorkspaceSecrets: workspaceSecrets, SecretNamespace: own, Version: app.Version, Logger: logger,
	}, profiles, nil
}
