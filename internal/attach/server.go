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
	"sync/atomic"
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
	// does not get to say which session it is. An error that wraps
	// ErrUnavailable says the credential could not be checked just now.
	Authenticate(r *http.Request) (Identity, error)
	// Session returns the session the relay's sandbox belongs to. A relay
	// in a warm sandbox belongs to none yet: Session waits until it does,
	// or until ctx is done.
	Session(ctx context.Context, who Identity) (sessionID string, err error)
	// Setup describes the session's workspace and harness session.
	Setup(ctx context.Context, sessionID string) (Setup, error)
}

// ErrUnavailable is wrapped by a Backend that could not check a credential:
// what it asks was out of reach. It says nothing about the credential, and
// the relay is to come back, where any other error turns it away for good.
var ErrUnavailable = errors.New("the credential could not be checked")

// RetryAfter is what a relay turned away with ErrUnavailable is told to wait,
// in seconds.
const RetryAfter = "2"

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
	// Resume returns the checkpoint of the session's last link; its State
	// is empty when there was none. It is engine.Engine.Checkpoint.
	Resume func(ctx context.Context, sessionID string) (engine.Checkpoint, error)
	// Failed is told when a session's harness could not be set up.
	Failed func(sessionID string, err error)
	// Lost is told when a session's harness turns out to be gone.
	Lost func(sessionID string, err error)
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
	if errors.Is(err, ErrUnavailable) {
		// Not a refusal: 401 would end a relay whose harness is running.
		s.log().Warn("relay attach put off", "error", err)
		w.Header().Set("Retry-After", RetryAfter)
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return
	}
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
	closeWith := func(code int, err error) {
		t.once.Do(func() { close(t.done) })
		t.wm.Lock()
		_ = ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, truncate(err.Error(), 100)), time.Now().Add(time.Second))
		t.wm.Unlock()
		_ = ws.Close()
	}
	// refuse turns the relay away for good; later sends it to try again,
	// here or on another replica.
	refuse := func(err error) {
		s.log().Warn("relay attach failed", "relay", string(who), "error", err)
		closeWith(relay.CloseRefused, err)
	}
	later := func(err error) {
		s.log().Warn("relay attach put off", "relay", string(who), "error", err)
		closeWith(relay.CloseRetry, err)
	}
	hello, err := t.read()
	if err != nil {
		refuse(fmt.Errorf("read attach frame: %w", err))
		return
	}
	if hello.LastAckedSeq == nil || hello.V > relay.Version {
		refuse(errors.New("the relay did not open with a hello this orchestrator understands"))
		return
	}
	zero := int64(0)
	if !hello.Started {
		// A fresh relay has nothing to resume and may wait long for a
		// session; it is told so at once.
		if err := t.write(relay.Frame{LastAckedSeq: &zero}); err != nil {
			refuse(err)
			return
		}
	}

	// A warm sandbox waits here, for as long as it stays connected. It is
	// pinged and read from meanwhile: its pongs say it is still there, and
	// a relay that closed, or went silent, is noticed. It has nothing to
	// say yet; if it does, that is kept for whoever reads next.
	waiting, stopWaiting := context.WithCancel(context.Background())
	go func() {
		tick := time.NewTicker(relay.PingEvery)
		defer tick.Stop()
		for {
			select {
			case <-waiting.Done():
				return
			case <-tick.C:
				if err := t.ping(); err != nil {
					stopWaiting()
					return
				}
			}
		}
	}()
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		if t.watch(waiting) != nil {
			stopWaiting()
		}
	}()
	sessionID, err := s.Backend.Session(waiting, who)
	gone := waiting.Err() != nil
	stopWaiting()
	<-watched // one reader at a time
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

	// Where the session's last link got to, if it had one.
	var at engine.Checkpoint
	if s.Resume != nil {
		if at, err = s.Resume(ctx, sessionID); err != nil {
			later(err) // the store cannot be read now; nothing is lost
			return
		}
	}
	var link *acplink.Link
	switch {
	case hello.Started && len(at.State) > 0:
		// The relay comes back with its harness running: go on from what
		// is stored, and have the relay send the rest again.
		t.seq.Store(at.Seq)
		if err := t.write(relay.Frame{LastAckedSeq: &at.Seq}); err != nil {
			later(err)
			return
		}
		t.alive()
		go t.keepalive()
		if link, err = acplink.Resume(t, at); err != nil {
			fail(err)
			return
		}
	case len(at.State) > 0:
		// A new relay for a session that had a harness: that one is gone,
		// and its conversation with it. The engine fails the session.
		if s.Lost != nil {
			s.Lost(sessionID, errors.New("the harness was restarted"))
		}
		refuse(errors.New("the session's harness was restarted"))
		return
	default:
		// The harness is set up from the start. A relay that was started
		// by a replica that did not get to store the outcome has kept the
		// harness's answers and sends them again. The one to initialize is
		// taken as this replica's own; the session that replica asked for
		// is left alone, and with it the control-plane token it was given,
		// which the one minted here has replaced.
		if hello.Started {
			if err := t.write(relay.Frame{LastAckedSeq: &zero}); err != nil {
				later(err)
				return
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
		if link, err = acplink.Open(ctx, t, setup.ACP); err != nil {
			if t.Dropped(err) || ctx.Err() == nil && errors.Is(err, acp.ErrClosed) {
				later(err)
				return
			}
			fail(err)
			return
		}
	}
	if err := s.Attach(ctx, sessionID, link); err != nil {
		s.log().Warn("relay attach refused", "session", sessionID, "error", err)
		var ee *engine.Error
		if errors.As(err, &ee) {
			link.Close() // the session is over
		} else {
			link.Detach() // the store, most likely: come back
		}
	}
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// transport is the orchestrator's end of a relay connection, as an ACP
// transport that can be resumed.
type transport struct {
	ws *websocket.Conn

	wm sync.Mutex // one writer at a time

	// in carries what the pump reads, one frame at a time, and is closed
	// when reading has failed with readErr. held is a frame, or the end,
	// taken by watch and still to be read.
	in      chan relay.Frame
	readErr error
	held    *relay.Frame
	ended   bool

	// onResult belongs to the reader.
	onResult func(json.RawMessage)
	// seq is the highest Seq taken from the relay. Frames up to it are
	// skipped: on a resumed connection they are the ones already stored.
	seq atomic.Int64

	done chan struct{}
	once sync.Once
}

var _ acplink.Resumable = (*transport)(nil)

func newTransport(ws *websocket.Conn) *transport {
	ws.SetReadLimit(relay.MaxFrame)
	t := &transport{ws: ws, done: make(chan struct{}), in: make(chan relay.Frame)}
	t.alive()
	ws.SetPongHandler(func(string) error { t.alive(); return nil })
	go t.pump()
	return t
}

// pump reads the connection for as long as it lasts, whether or not anybody
// wants a frame just now: pongs and a closing frame are only ever seen by
// reading. It hands over one frame at a time, so a relay that is not
// listened to is not read ahead of either.
func (t *transport) pump() {
	defer close(t.in)
	for {
		// Silence counts from when the relay is listened to: time spent
		// handing a frame over is not the relay's.
		t.alive()
		_, raw, err := t.ws.ReadMessage()
		var f relay.Frame
		if err == nil {
			err = json.Unmarshal(raw, &f)
		}
		if err != nil {
			t.readErr = err
			return
		}
		select {
		case t.in <- f:
		case <-t.done:
			t.readErr = errors.New("attach: the connection was closed")
			return
		}
	}
}

// watch waits until ctx is done or the relay says something or goes away,
// which it reports as an error. What it took is read next.
func (t *transport) watch(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return nil
	case f, ok := <-t.in:
		if !ok {
			t.ended = true
			return t.readErr
		}
		t.held = &f
		return nil
	}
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

func (t *transport) ping() error {
	t.wm.Lock()
	defer t.wm.Unlock()
	return t.ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(relay.WriteWait))
}

// read returns the relay's next frame. One goroutine reads at a time.
func (t *transport) read() (relay.Frame, error) {
	if f := t.held; f != nil {
		t.held = nil
		return *f, nil
	}
	if !t.ended {
		if f, ok := <-t.in; ok {
			return f, nil
		}
		t.ended = true
	}
	return relay.Frame{}, t.readErr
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
			if err := t.ping(); err != nil {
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
			if f.Seq <= t.seq.Load() {
				continue // already taken
			}
			t.seq.Store(f.Seq)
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

// Seq implements acplink.Resumable.
func (t *transport) Seq() int64 { return t.seq.Load() }

// Ack implements acplink.Resumable. A failed write is the reader's to
// notice; the relay keeps what was not acknowledged.
func (t *transport) Ack(seq int64) { _ = t.write(relay.Frame{Ack: &seq}) }

// Dropped implements acplink.Resumable: the relay comes back unless it said
// that its harness is gone.
func (t *transport) Dropped(err error) bool {
	var ce *websocket.CloseError
	return !errors.As(err, &ce) || ce.Code != websocket.CloseGoingAway
}

func (t *transport) close(code int) error {
	t.once.Do(func() { close(t.done) })
	t.wm.Lock()
	_ = t.ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, ""), time.Now().Add(time.Second))
	t.wm.Unlock()
	return t.ws.Close()
}

// Close implements acp.Transport: the session is over, and so is the relay.
func (t *transport) Close() error { return t.close(relay.CloseEnded) }

// Abort drops the connection with no closing frame.
func (t *transport) Abort() {
	t.once.Do(func() { close(t.done) })
	_ = t.ws.Close()
}

// Detach implements acplink.Resumable.
func (t *transport) Detach() { _ = t.close(relay.CloseRetry) }
