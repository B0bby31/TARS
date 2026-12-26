// Package streamproxy lets a client watch a session's screen or terminal.
// It checks a viewer token, connects to the view inside the sandbox, and
// copies frames from the sandbox to the client. From the client it passes
// on only what watching needs. It holds no secret: the tokens are verified
// with public keys.
package streamproxy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/b0bby31/tars/internal/viewtoken"
)

const (
	// Subprotocol is the one the proxy speaks and answers with.
	Subprotocol = "live-view-v1"
	// bearerPrefix marks the offered subprotocol that carries the token.
	bearerPrefix = "bearer."
	// PathPrefix is where views are served: PathPrefix + viewId.
	PathPrefix = "/v1/views/"

	kindVNC      = "vnc"
	kindTerminal = "terminal_pty"

	maxMessage = 16 << 20
	writeWait  = 30 * time.Second
	// defaultPingEvery is how often a viewer is pinged.
	defaultPingEvery = 30 * time.Second
)

// Upstream says how views inside sandboxes are reached.
type Upstream struct {
	// Router is the sandbox router's address, such as
	// ws://sandbox-router-svc.agent-sandboxes.svc.cluster.local:8080. It is
	// told the sandbox in X-Sandbox-* headers. Empty, the sandbox's own
	// DNS name is dialled.
	Router string
	// Namespace is the sandboxes' namespace.
	Namespace string
	// Port is the port Hands serves views on.
	Port int
	// ClusterDomain defaults to cluster.local.
	ClusterDomain string
}

// Dial connects to a view. The path is the same in every sandbox:
// /views/<kind>.
func (u Upstream) Dial(ctx context.Context, c viewtoken.Claims) (*websocket.Conn, error) {
	if !dnsLabel(c.Sandbox) {
		return nil, fmt.Errorf("%q is not a sandbox name", c.Sandbox)
	}
	// The kind becomes part of the path.
	if c.Kind != kindVNC && c.Kind != kindTerminal {
		return nil, fmt.Errorf("%q is not a kind of view", c.Kind)
	}
	header := http.Header{}
	target := u.Router
	if target == "" {
		domain := u.ClusterDomain
		if domain == "" {
			domain = "cluster.local"
		}
		target = fmt.Sprintf("ws://%s.%s.svc.%s:%d", c.Sandbox, u.Namespace, domain, u.Port)
	} else {
		header.Set("X-Sandbox-ID", c.Sandbox)
		header.Set("X-Sandbox-Namespace", u.Namespace)
		header.Set("X-Sandbox-Port", strconv.Itoa(u.Port))
	}
	dialer := websocket.Dialer{HandshakeTimeout: 15 * time.Second}
	conn, res, err := dialer.DialContext(ctx, strings.TrimSuffix(target, "/")+"/views/"+c.Kind, header)
	if err != nil {
		if res != nil {
			return nil, fmt.Errorf("%w (status %d)", err, res.StatusCode)
		}
		return nil, err
	}
	return conn, nil
}

func dnsLabel(s string) bool {
	if s == "" || len(s) > 63 || s[0] == '-' || s[len(s)-1] == '-' {
		return false
	}
	return strings.Trim(s, "abcdefghijklmnopqrstuvwxyz0123456789-") == ""
}

// Proxy serves views to clients.
type Proxy struct {
	Verifier *viewtoken.Verifier
	// Dial connects to the view a token names.
	Dial func(ctx context.Context, c viewtoken.Claims) (*websocket.Conn, error)
	// MaxViewers bounds the connections served at once; 0 means no bound.
	MaxViewers int
	// PingEvery is how often a viewer is pinged; one that has answered
	// nothing for more than twice as long is taken for gone. 0 means 30s.
	PingEvery time.Duration
	Now       func() time.Time
	Logger    *slog.Logger

	viewers atomic.Int64
}

func (p *Proxy) log() *slog.Logger {
	if p.Logger != nil {
		return p.Logger
	}
	return slog.Default()
}

// Handler serves the views, and /healthz for probes.
func (p *Proxy) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET "+PathPrefix+"{viewId}", p.serve)
	return mux
}

// token finds the viewer token: in an offered subprotocol, as browsers
// send it, or in the Authorization header. A token in the query string is
// not looked at.
func token(r *http.Request) string {
	for _, offered := range websocket.Subprotocols(r) {
		if t, ok := strings.CutPrefix(offered, bearerPrefix); ok {
			return t
		}
	}
	t, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return t
}

var upgrader = websocket.Upgrader{
	// The answer names this subprotocol when the client offered it, and
	// never the one that carried the token.
	Subprotocols: []string{Subprotocol},
	// The token is the credential, not a cookie: any page that has one may
	// connect, and a page that has none gets nothing.
	CheckOrigin: func(*http.Request) bool { return true },
}

func (p *Proxy) serve(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	if p.Now != nil {
		now = p.Now()
	}
	claims, err := p.Verifier.Verify(token(r), now)
	if err != nil || claims.View != r.PathValue("viewId") || (claims.Kind != kindVNC && claims.Kind != kindTerminal) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if !websocket.IsWebSocketUpgrade(r) {
		http.Error(w, "this is a WebSocket endpoint", http.StatusUpgradeRequired)
		return
	}
	if n := p.viewers.Add(1); p.MaxViewers > 0 && n > int64(p.MaxViewers) {
		p.viewers.Add(-1)
		http.Error(w, "too many viewers", http.StatusServiceUnavailable)
		return
	}
	defer p.viewers.Add(-1)

	upstream, err := p.Dial(r.Context(), claims)
	if err != nil {
		p.log().Warn("view unreachable", "view", claims.View, "session", claims.Session, "error", err)
		http.Error(w, "the view cannot be reached", http.StatusBadGateway)
		return
	}
	defer upstream.Close()
	client, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return // Upgrade has answered
	}
	defer client.Close()
	client.SetReadLimit(maxMessage)
	upstream.SetReadLimit(maxMessage)
	p.log().Info("viewer connected", "view", claims.View, "session", claims.Session, "kind", claims.Kind)

	// A viewer that went away without saying so answers no ping: its read
	// times out, which ends the connection and frees its place.
	every := p.PingEvery
	if every <= 0 {
		every = defaultPingEvery
	}
	alive := func() { _ = client.SetReadDeadline(time.Now().Add(2*every + every/2)) }
	alive()
	client.SetPongHandler(func(string) error { alive(); return nil })
	stopPings := make(chan struct{})
	defer close(stopPings)
	go func() {
		tick := time.NewTicker(every)
		defer tick.Stop()
		for {
			select {
			case <-stopPings:
				return
			case <-tick.C:
				// Control frames may be written beside the copy to the client.
				if client.WriteControl(websocket.PingMessage, nil, time.Now().Add(every)) != nil {
					return
				}
			}
		}
	}()

	done := make(chan error, 2)
	go func() { done <- toClient(client, upstream) }()
	go func() { done <- fromClient(client, upstream, claims.Kind, alive) }()
	err = <-done
	// Whichever side ended, the other is told and both are closed, which
	// ends the second copy.
	code, text := websocket.CloseNormalClosure, ""
	var ce *websocket.CloseError
	switch {
	case errors.Is(err, errRFB):
		code, text = websocket.ClosePolicyViolation, "view-only"
	case errors.As(err, &ce) && ce.Code != websocket.CloseNoStatusReceived && ce.Code != websocket.CloseAbnormalClosure:
		code, text = ce.Code, ce.Text
	case err != nil && !errors.As(err, &ce):
		code = websocket.CloseGoingAway
	}
	deadline := time.Now().Add(time.Second)
	_ = client.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, text), deadline)
	_ = upstream.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), deadline)
	client.Close()
	upstream.Close()
	<-done
	p.log().Info("viewer gone", "view", claims.View, "session", claims.Session, "seconds", int(time.Since(now).Seconds()))
}

// toClient copies the sandbox's frames to the viewer, as they are.
func toClient(client, upstream *websocket.Conn) error {
	for {
		typ, data, err := upstream.ReadMessage()
		if err != nil {
			return err
		}
		_ = client.SetWriteDeadline(time.Now().Add(writeWait))
		if err := client.WriteMessage(typ, data); err != nil {
			return err
		}
	}
}

// fromClient reads what the viewer sends, so that pings and closes are
// handled, and passes on only what its kind of view needs in order to be
// watched: for a terminal nothing, for a screen what rfbFilter lets through.
// alive is told of every message: a viewer that sends is there.
func fromClient(client, upstream *websocket.Conn, kind string, alive func()) error {
	var filter *rfbFilter
	if kind == kindVNC {
		filter = &rfbFilter{}
	}
	for {
		typ, data, err := client.ReadMessage()
		if err != nil {
			return err
		}
		alive()
		if filter == nil || typ != websocket.BinaryMessage {
			continue
		}
		out, err := filter.filter(data)
		if err != nil {
			return err
		}
		if len(out) == 0 {
			continue
		}
		_ = upstream.SetWriteDeadline(time.Now().Add(writeWait))
		if err := upstream.WriteMessage(websocket.BinaryMessage, out); err != nil {
			return err
		}
	}
}
