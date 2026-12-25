package hands

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
)

// Terminal is what the terminal view shows: the commands run_command runs
// and what they print, as a terminal would show them. It is a record to
// watch, not a terminal to type into: nothing reads from it.
type Terminal struct {
	// Cols and Rows are the size viewers are told.
	Cols, Rows int

	mu sync.Mutex
	// ring holds the scrollback: the size bytes that end before next.
	ring       []byte
	next, size int
	// dropped is whether older output has been overwritten.
	dropped bool
	subs    map[chan []byte]struct{}
}

// terminalScrollback is how much a viewer who connects late is shown.
const terminalScrollback = 256 << 10

// NewTerminal returns an empty terminal of the usual size.
func NewTerminal() *Terminal {
	return &Terminal{Cols: 120, Rows: 40, subs: map[chan []byte]struct{}{}}
}

// Write adds output. Line feeds become what a terminal expects.
func (t *Terminal) Write(p []byte) (int, error) {
	if t == nil || len(p) == 0 {
		return len(p), nil
	}
	out := bytes.ReplaceAll(bytes.ReplaceAll(p, []byte("\r\n"), []byte("\n")), []byte("\n"), []byte("\r\n"))
	t.mu.Lock()
	defer t.mu.Unlock()
	t.remember(out)
	for sub := range t.subs {
		select {
		case sub <- out:
		default:
			// A viewer that does not keep up is dropped; it can connect
			// again and gets the scrollback.
			delete(t.subs, sub)
			close(sub)
		}
	}
	return len(p), nil
}

// remember puts out into the ring, over the oldest output once it is full,
// so that a write costs what it writes and not the whole scrollback.
func (t *Terminal) remember(out []byte) {
	if t.ring == nil {
		t.ring = make([]byte, terminalScrollback)
	}
	if len(out) > len(t.ring) {
		out = out[len(out)-len(t.ring):]
		t.dropped = true
	}
	if t.size+len(out) > len(t.ring) {
		t.dropped = true
	}
	n := copy(t.ring[t.next:], out)
	copy(t.ring, out[n:])
	t.next = (t.next + len(out)) % len(t.ring)
	t.size = min(t.size+len(out), len(t.ring))
}

// scrollback is the ring's content, oldest first. Once output has been
// dropped the oldest byte is wherever the ring happened to wrap, so it
// starts at the first whole line: not inside a character or, as far as
// lines go, an escape sequence.
func (t *Terminal) scrollback() []byte {
	out := make([]byte, 0, t.size)
	start := (t.next - t.size + len(t.ring)) % max(len(t.ring), 1)
	if start+t.size <= len(t.ring) {
		out = append(out, t.ring[start:start+t.size]...)
	} else {
		out = append(append(out, t.ring[start:]...), t.ring[:t.next]...)
	}
	if !t.dropped {
		return out
	}
	if i := bytes.IndexByte(out, '\n'); i >= 0 {
		return out[i+1:]
	}
	// One line longer than the scrollback: at least no torn character.
	for len(out) > 0 && !utf8.RuneStart(out[0]) {
		out = out[1:]
	}
	return out
}

// watch returns what has been shown so far and a channel of what follows.
// The channel is closed when the viewer falls behind.
func (t *Terminal) watch() (scrollback []byte, live chan []byte, stop func()) {
	t.mu.Lock()
	defer t.mu.Unlock()
	live = make(chan []byte, 256)
	t.subs[live] = struct{}{}
	return t.scrollback(), live, func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		if _, ok := t.subs[live]; ok {
			delete(t.subs, live)
			close(live)
		}
	}
}

// Views serves a sandbox's live views over WebSocket, on a port of its own:
// /views/terminal_pty and, where there is a desktop, /views/vnc. It
// authenticates nobody. The network policy admits only the sandbox router,
// and what a viewer may send is decided before it gets here, by the stream
// proxy; a sandbox is not trusted to police its own viewers.
type Views struct {
	Terminal *Terminal
	// VNC is the address of the sandbox's VNC server, such as
	// 127.0.0.1:5900. Empty, there is no screen to watch.
	VNC string
}

var viewUpgrader = websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

// Handler returns the views' HTTP handler.
func (v *Views) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	if v.Terminal != nil {
		mux.HandleFunc("GET /views/terminal_pty", v.terminal)
	}
	if v.VNC != "" {
		mux.HandleFunc("GET /views/vnc", v.vnc)
	}
	return mux
}

const viewWriteWait = 30 * time.Second

// discard reads and drops what a viewer sends, so that pings and closes
// are handled, and reports when the viewer is gone.
func discard(conn *websocket.Conn) <-chan struct{} {
	gone := make(chan struct{})
	go func() {
		defer close(gone)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()
	return gone
}

func (v *Views) terminal(w http.ResponseWriter, r *http.Request) {
	conn, err := viewUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(64 << 10)
	gone := discard(conn)
	scrollback, live, stop := v.Terminal.watch()
	defer stop()

	send := func(typ int, data []byte) error {
		_ = conn.SetWriteDeadline(time.Now().Add(viewWriteWait))
		return conn.WriteMessage(typ, data)
	}
	size, _ := json.Marshal(map[string]any{"type": "resize", "cols": v.Terminal.Cols, "rows": v.Terminal.Rows})
	if send(websocket.TextMessage, size) != nil {
		return
	}
	if len(scrollback) > 0 && send(websocket.BinaryMessage, scrollback) != nil {
		return
	}
	for {
		select {
		case <-gone:
			return
		case <-r.Context().Done():
			return
		case out, ok := <-live:
			if !ok {
				_ = conn.WriteControl(websocket.CloseMessage,
					websocket.FormatCloseMessage(websocket.CloseTryAgainLater, "fell behind"), time.Now().Add(time.Second))
				return
			}
			if send(websocket.BinaryMessage, out) != nil {
				return
			}
		}
	}
}

// vnc carries RFB between a viewer's WebSocket and the VNC server's TCP
// port, in binary frames, as noVNC expects.
func (v *Views) vnc(w http.ResponseWriter, r *http.Request) {
	var d net.Dialer
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	server, err := d.DialContext(ctx, "tcp", v.VNC)
	cancel()
	if err != nil {
		http.Error(w, "the desktop is not running", http.StatusServiceUnavailable)
		return
	}
	defer server.Close()
	conn, err := viewUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(1 << 20)

	done := make(chan struct{}, 2)
	go func() {
		defer func() { done <- struct{}{} }()
		buf := make([]byte, 64<<10)
		for {
			n, err := server.Read(buf)
			if n > 0 {
				_ = conn.SetWriteDeadline(time.Now().Add(viewWriteWait))
				if conn.WriteMessage(websocket.BinaryMessage, buf[:n]) != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	go func() {
		defer func() { done <- struct{}{} }()
		for {
			typ, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if typ != websocket.BinaryMessage {
				continue
			}
			if _, err := server.Write(data); err != nil {
				return
			}
		}
	}()
	<-done
	_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
	conn.Close()
	server.Close()
	<-done
}

// ServeViews serves the views on addr until ctx is done.
func ServeViews(ctx context.Context, addr string, v *Views) error {
	srv := &http.Server{Addr: addr, Handler: v.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

var _ io.Writer = (*Terminal)(nil)
