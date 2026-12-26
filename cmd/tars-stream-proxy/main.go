// Command tars-stream-proxy lets clients watch live views of session
// sandboxes. It holds public keys and nothing else: no database, no
// Kubernetes access, no secret.
package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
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

// keyReload is how often the key file is read again. A mounted ConfigMap
// takes about a minute to change in the pod as it is.
const keyReload = 30 * time.Second

func readKeys(file string) (raw []byte, keys []ed25519.PublicKey, err error) {
	if raw, err = os.ReadFile(file); err != nil {
		return nil, nil, err
	}
	keys, err = viewtoken.ParsePublicKeys(raw)
	return raw, keys, err
}

// watchKeys reads the key file again every so often and has the verifier
// trust what it holds now, so that a signing key can be replaced without
// restarting the proxy. A file that cannot be read or parsed changes
// nothing: the keys trusted so far stay.
func watchKeys(ctx context.Context, file string, current []byte, every time.Duration, v *viewtoken.Verifier, logger *slog.Logger) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		raw, keys, err := readKeys(file)
		switch {
		case err != nil:
			logger.Warn("the public keys could not be loaded again; keeping the ones in use", "error", err)
		case !bytes.Equal(raw, current):
			v.SetKeys(keys...)
			current = raw
			logger.Info("public keys loaded again", "keys", len(keys))
		}
	}
}

func run() int {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	keyFile := os.Getenv("TARS_VIEWER_PUBLIC_KEYS_FILE")
	if keyFile == "" {
		logger.Error("TARS_VIEWER_PUBLIC_KEYS_FILE is required: the public keys viewer tokens are checked with")
		return 1
	}
	raw, keys, err := readKeys(keyFile)
	if err != nil {
		logger.Error("load the public keys", "error", err)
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
	verifier := viewtoken.NewVerifier(keys...)
	proxy := &streamproxy.Proxy{Verifier: verifier, Dial: upstream.Dial, MaxViewers: max(maxViewers, 0), Logger: logger}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go watchKeys(ctx, keyFile, raw, keyReload, verifier, logger)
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
