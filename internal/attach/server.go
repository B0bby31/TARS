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

	"github.com/b0bby31/tars/internal/acplink"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/relay"
)

// Backend knows which session a relay belongs to and what its harness is to
// be told.
type Backend interface {
	// Authenticate derives the session from the relay's credential. The
	// relay does not get to say which session it is.
	Authenticate(r *http.Request) (sessionID string, err error)
	// Setup describes the session's workspace and harness session.
	Setup(ctx context.Context, sessionID string) (Setup, error)
}

// Setup is what a newly attached relay and its harness are told.
type Setup struct {
	Start relay.Start
	ACP   acplink.Setup
}

// Server is the attach listener: it accepts relays, sets their harness up
// over ACP and hands the resulting link to the engine.
type Server struct {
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
	sessionID, err := s.Backend.Authenticate(r)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return // Upgrade has answered
	}
	// The connection outlives this request.
	go s.serve(sessionID, ws)
}

func (s *Server) serve(sessionID string, ws *websocket.Conn) {
	timeout := s.SetupTimeout
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	fail := func(err error) {
		s.log().Warn("relay attach failed", "session", sessionID, "error", err)
		_ = ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseInternalServerErr, truncate(err.Error(), 100)), time.Now().Add(time.Second))
		_ = ws.Close()
		if s.Failed != nil {
			s.Failed(sessionID, err)
		}
	}
	t := newTransport(ws)
	setup, err := s.Backend.Setup(ctx, sessionID)
	if err != nil {
		fail(err)
		return
	}
	// The relay says where it is; a fresh one is at zero. Resuming a relay
	// that has already run is not supported yet, so anything else is refused.
	hello, err := t.read()
	if err != nil {
		fail(fmt.Errorf("read attach frame: %w", err))
		return
	}
	if hello.LastAckedSeq == nil || *hello.LastAckedSeq != 0 {
		fail(errors.New("the relay did not open with lastAckedSeq 0"))
		return
	}
	zero := int64(0)
	if err := t.write(relay.Frame{LastAckedSeq: &zero}); err == nil {
		err = t.write(relay.Frame{Start: &setup.Start})
	}
	if err != nil {
		fail(err)
		return
	}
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
	alive := func() { _ = ws.SetReadDeadline(time.Now().Add(relay.DeadAfter)) }
	alive()
	ws.SetPongHandler(func(string) error { alive(); return nil })
	return t
}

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
