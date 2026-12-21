// Package attach is the orchestrator's attach listener: it accepts relays
// on the internal port, sets their harness up over ACP and hands the engine
// an agent link.
package attach

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/acplink"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/relay"
)

// Backend knows who a relay is, which session it belongs to and what its
// harness is to be told.
type Backend interface {
	// Authenticate says who the relay is, from its credential. The relay
	// does not get to say which session it is.
	Authenticate(r *http.Request) (Identity, error)
	// Session returns the session the relay's sandbox belongs to. A relay
	// in a warm sandbox belongs to none yet: Session waits until it does,
	// or until ctx is done.
	Session(ctx context.Context, who Identity) (sessionID string, err error)
	// Setup describes the session's workspace and harness session.
	Setup(ctx context.Context, sessionID string) (Setup, error)
}

// Servers returns MCP servers a session gets besides those of its runtime.
type Servers func(ctx context.Context, sessionID string) ([]acp.MCPServer, error)

// Identity names an authenticated relay; its meaning is the Backend's.
type Identity string

// Setup is what a newly attached relay and its harness are told.
type Setup struct {
	Start relay.Start
	ACP   acplink.Setup
}

// Server is the attach listener: it accepts relays, sets their harness up
// over ACP and hands the resulting link to the engine.
type Server struct {
	// Servers, when set, adds MCP servers to every session's setup.
	Servers Servers
	Backend Backend
	// Attach is engine.Engine.Attach.
	Attach func(ctx context.Context, sessionID string, link engine.Link) error
	// Failed is told when a session's harness could not be set up.
	Failed func(sessionID string, err error)
	// SetupTimeout bounds workspace preparation, harness start and the ACP
	// handshake together. Zero means two minutes.
	SetupTimeout time.Duration
	Logger       *slog.Logger
}

var upgrader = websocket.Upgrader{ReadBufferSize: 64 << 10, WriteBufferSize: 64 << 10}

func (s *Server) log() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return slog.Default()
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	who, err := s.Backend.Authenticate(r)
	if err != nil {
		s.log().Warn("relay attach refused", "error", err)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return // Upgrade has answered
	}
	// The connection outlives this request.
	go s.serve(who, ws)
}

func (s *Server) serve(who Identity, ws *websocket.Conn) {
	t := newTransport(ws)
	refuse := func(err error) {
		s.log().Warn("relay attach failed", "relay", string(who), "error", err)
		_ = ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseInternalServerErr, truncate(err.Error(), 100)), time.Now().Add(time.Second))
		_ = ws.Close()
	}
	// The relay says where it is; a fresh one is at zero. Resuming a relay
	// that has already run is not supported yet, so anything else is refused.
	hello, err := t.read()
	if err != nil {
		refuse(fmt.Errorf("read attach frame: %w", err))
		return
	}
	if hello.LastAckedSeq == nil || *hello.LastAckedSeq != 0 {
		refuse(errors.New("the relay did not open with lastAckedSeq 0"))
		return
	}
	zero := int64(0)
	if err := t.write(relay.Frame{LastAckedSeq: &zero}); err != nil {
		refuse(err)
		return
	}

	// A warm sandbox waits here, for as long as it stays connected. Nothing
	// is read meanwhile, so pings are what notice a relay that went away.
	waiting, stopWaiting := context.WithCancel(context.Background())
	go func() {
		tick := time.NewTicker(relay.PingEvery)
		defer tick.Stop()
		for {
			select {
			case <-waiting.Done():
				return
			case <-tick.C:
				if err := ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(relay.WriteWait)); err != nil {
					stopWaiting()
					return
				}
			}
		}
	}()
	sessionID, err := s.Backend.Session(waiting, who)
	gone := waiting.Err() != nil
	stopWaiting()
	if err != nil {
		if gone {
			err = errors.New("the relay went away before its sandbox was claimed")
		}
		refuse(err)
		return
	}

	timeout := s.SetupTimeout
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	fail := func(err error) {
		refuse(err)
		if s.Failed != nil {
			s.Failed(sessionID, err)
		}
	}
	setup, err := s.Backend.Setup(ctx, sessionID)
	if err != nil {
		fail(err)
		return
	}
	if s.Servers != nil {
		more, err := s.Servers(ctx, sessionID)
		if err != nil {
			fail(err)
			return
		}
		setup.ACP.MCPServers = append(setup.ACP.MCPServers, more...)
	}
	if err := t.write(relay.Frame{Start: &setup.Start}); err != nil {
		fail(err)
		return
	}
	t.alive()
	go t.keepalive()
	link, err := acplink.Open(ctx, t, setup.ACP)
	if err != nil {
		fail(err)
		return
	}
	if err := s.Attach(ctx, sessionID, link); err != nil {
		s.log().Warn("relay attach refused", "session", sessionID, "error", err)
		link.Close()
	}
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// transport is the orchestrator's end of a relay connection, as an ACP
// transport.
type transport struct {
	ws *websocket.Conn

	wm sync.Mutex // one writer at a time

	// The rest belongs to the reader.
	onResult func(json.RawMessage)
	seq      int64 // highest Seq received
	acked    int64
	ackedAt  time.Time

	done chan struct{}
	once sync.Once
}

func newTransport(ws *websocket.Conn) *transport {
	ws.SetReadLimit(relay.MaxFrame)
	t := &transport{ws: ws, done: make(chan struct{})}
	t.alive()
	ws.SetPongHandler(func(string) error { t.alive(); return nil })
	return t
}

// alive pushes back the moment the relay is taken for dead.
func (t *transport) alive() { _ = t.ws.SetReadDeadline(time.Now().Add(relay.DeadAfter)) }

func (t *transport) write(f relay.Frame) error {
	raw, err := json.Marshal(f)
	if err != nil {
		return err
	}
	t.wm.Lock()
	defer t.wm.Unlock()
	_ = t.ws.SetWriteDeadline(time.Now().Add(relay.WriteWait))
	return t.ws.WriteMessage(websocket.TextMessage, raw)
}

func (t *transport) read() (relay.Frame, error) {
	var f relay.Frame
	_, raw, err := t.ws.ReadMessage()
	if err != nil {
		return f, err
	}
	_ = t.ws.SetReadDeadline(time.Now().Add(relay.DeadAfter))
	return f, json.Unmarshal(raw, &f)
}

// keepalive pings the relay until the transport closes, so that a peer that
// vanished is noticed.
func (t *transport) keepalive() {
	tick := time.NewTicker(relay.PingEvery)
	defer tick.Stop()
	for {
		select {
		case <-t.done:
			return
		case <-tick.C:
			if err := t.ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(relay.WriteWait)); err != nil {
				return
			}
		}
	}
}

// OnResult implements acplink.ResultSource.
func (t *transport) OnResult(fn func(json.RawMessage)) { t.onResult = fn }

// Send implements acp.Transport.
func (t *transport) Send(msg json.RawMessage) error { return t.write(relay.Frame{Payload: msg}) }

// Recv implements acp.Transport.
func (t *transport) Recv() (json.RawMessage, error) {
	for {
		f, err := t.read()
		if err != nil {
			return nil, err
		}
		if f.Seq > 0 {
			if f.Seq <= t.seq {
				continue // already taken
			}
			t.seq = f.Seq
			// Acknowledge now and then rather than once a frame.
			if t.seq-t.acked >= 32 || time.Since(t.ackedAt) > 250*time.Millisecond {
				t.acked, t.ackedAt = t.seq, time.Now()
				seq := t.seq
				if err := t.write(relay.Frame{Ack: &seq}); err != nil {
					return nil, err
				}
			}
		}
		switch {
		case f.Result != nil:
			if t.onResult != nil {
				t.onResult(f.Result)
			}
		case f.Payload != nil:
			return f.Payload, nil
		}
	}
}

// Close implements acp.Transport.
func (t *transport) Close() error {
	t.once.Do(func() { close(t.done) })
	_ = t.ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
	return t.ws.Close()
}
