// Command tars-stream-proxy lets clients watch live views of session
// sandboxes. It holds public keys and nothing else: no database, no
// Kubernetes access, no secret.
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

	"github.com/b0bby31/tars/internal/streamproxy"
	"github.com/b0bby31/tars/internal/viewtoken"
)

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func main() { os.Exit(run()) }

func run() int {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	keyFile := os.Getenv("TARS_VIEWER_PUBLIC_KEYS_FILE")
	if keyFile == "" {
		logger.Error("TARS_VIEWER_PUBLIC_KEYS_FILE is required: the public keys viewer tokens are checked with")
		return 1
	}
	raw, err := os.ReadFile(keyFile)
	if err != nil {
		logger.Error("read the public keys", "error", err)
		return 1
	}
	keys, err := viewtoken.ParsePublicKeys(raw)
	if err != nil {
		logger.Error("parse the public keys", "error", err)
		return 1
	}
	port, err := strconv.Atoi(env("TARS_VIEW_PORT", "8001"))
	if err != nil || port < 1 || port > 65535 {
		logger.Error("TARS_VIEW_PORT is not a port")
		return 1
	}
	maxViewers, _ := strconv.Atoi(os.Getenv("TARS_MAX_VIEWERS"))
	upstream := streamproxy.Upstream{
		Router:    os.Getenv("TARS_SANDBOX_ROUTER_URL"),
		Namespace: env("TARS_SANDBOX_NAMESPACE", "agent-sandboxes"),
		Port:      port, ClusterDomain: os.Getenv("TARS_CLUSTER_DOMAIN"),
	}
	proxy := &streamproxy.Proxy{Verifier: viewtoken.NewVerifier(keys...), Dial: upstream.Dial, MaxViewers: max(maxViewers, 0), Logger: logger}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	srv := &http.Server{Addr: env("TARS_LISTEN_ADDR", ":8082"), Handler: proxy.Handler(), ReadHeaderTimeout: 10 * time.Second}
	failed := make(chan error, 1)
	go func() {
		logger.Info("tars-stream-proxy starting", "addr", srv.Addr, "keys", len(keys), "router", upstream.Router)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			failed <- err
		}
	}()
	select {
	case err := <-failed:
		logger.Error("serve", "error", err)
		return 1
	case <-ctx.Done():
	}
	// Viewers are long-lived connections that Shutdown does not wait for;
	// they reconnect to another replica with a fresh token.
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdown)
	_ = srv.Close()
	return 0
}
