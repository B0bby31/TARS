package streamproxy

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/b0bby31/tars/internal/hands"
	"github.com/b0bby31/tars/internal/viewtoken"
)

// vncServer is a VNC server as far as a viewer's bytes go: it greets, and
// records everything it is sent.
type vncServer struct {
	addr string
	mu   sync.Mutex
	got  []byte
}

func newVNCServer(t *testing.T) *vncServer {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	s := &vncServer{addr: l.Addr().String()}
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				_, _ = conn.Write([]byte("RFB 003.008\n"))
				buf := make([]byte, 4096)
				for {
					n, err := conn.Read(buf)
					s.mu.Lock()
					s.got = append(s.got, buf[:n]...)
					s.mu.Unlock()
					if err != nil {
						return
					}
					// Every request for an update is answered, so the
					// test can tell when the server has read that far.
					if bytes.Contains(buf[:n], updateReq) {
						_, _ = conn.Write([]byte("update"))
					}
				}
			}()
		}
	}()
	return s
}

func (s *vncServer) received() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.got...)
}

type world struct {
	proxy    *httptest.Server
	signer   *viewtoken.Signer
	terminal *hands.Terminal
	vnc      *vncServer
	dialled  chan viewtoken.Claims
}

// newWorld is a sandbox's Hands with a terminal and a screen, the stream
// proxy in front of it, and the key the orchestrator signs with.
func newWorld(t *testing.T) *world {
	t.Helper()
	private, public, err := viewtoken.Generate()
	if err != nil {
		t.Fatal(err)
	}
	key, _ := viewtoken.ParsePrivateKey(private)
	keys, _ := viewtoken.ParsePublicKeys(public)
	w := &world{signer: viewtoken.NewSigner(key), terminal: hands.NewTerminal(), vnc: newVNCServer(t), dialled: make(chan viewtoken.Claims, 16)}
	sandbox := httptest.NewServer((&hands.Views{Terminal: w.terminal, VNC: w.vnc.addr}).Handler())
	t.Cleanup(sandbox.Close)
	// The router's part: it is told the sandbox in headers and forwards.
	router := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sandbox-ID") != "sandbox-1" || r.Header.Get("X-Sandbox-Namespace") != "agent-sandboxes" || r.Header.Get("X-Sandbox-Port") != "8001" {
			http.Error(rw, "no such sandbox", http.StatusBadGateway)
			return
		}
		if r.Header.Get("Authorization") != "" || len(websocket.Subprotocols(r)) != 0 {
			t.Errorf("the viewer's token went upstream: %v", r.Header)
		}
		up, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(sandbox.URL, "http")+r.URL.Path, nil)
		if err != nil {
			http.Error(rw, err.Error(), http.StatusBadGateway)
			return
		}
		defer up.Close()
		down, err := (&websocket.Upgrader{}).Upgrade(rw, r, nil)
		if err != nil {
			return
		}
		defer down.Close()
		go func() {
			defer up.Close()
			for {
				typ, data, err := down.ReadMessage()
				if err != nil || up.WriteMessage(typ, data) != nil {
					return
				}
			}
		}()
		for {
			typ, data, err := up.ReadMessage()
			if err != nil || down.WriteMessage(typ, data) != nil {
				return
			}
		}
	}))
	t.Cleanup(router.Close)
	upstream := Upstream{Router: "ws" + strings.TrimPrefix(router.URL, "http"), Namespace: "agent-sandboxes", Port: 8001}
	p := &Proxy{Verifier: viewtoken.NewVerifier(keys...), Dial: func(ctx context.Context, c viewtoken.Claims) (*websocket.Conn, error) {
		w.dialled <- c
		return upstream.Dial(ctx, c)
	}}
	w.proxy = httptest.NewServer(p.Handler())
	t.Cleanup(func() {
		w.proxy.CloseClientConnections()
		w.proxy.Close()
	})
	return w
}

func (w *world) token(t *testing.T, view, kind string, ttl time.Duration) string {
	t.Helper()
	token, _, err := w.signer.Sign(viewtoken.Claims{View: view, Session: "s1", Kind: kind, Sandbox: "sandbox-1"}, time.Now(), ttl)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func (w *world) url(view string) string {
	return "ws" + strings.TrimPrefix(w.proxy.URL, "http") + PathPrefix + view
}

// browser connects as a browser does: the token in an offered subprotocol.
func (w *world) browser(t *testing.T, view, token string) *websocket.Conn {
	t.Helper()
	d := websocket.Dialer{Subprotocols: []string{Subprotocol, "bearer." + token}}
	conn, res, err := d.Dial(w.url(view), http.Header{"Origin": {"https://app.example.com"}})
	if err != nil {
		t.Fatalf("connect: %v (%v)", err, res)
	}
	t.Cleanup(func() { conn.Close() })
	// Only the protocol is answered, never the token.
	if got := res.Header.Values("Sec-WebSocket-Protocol"); len(got) != 1 || got[0] != Subprotocol {
		t.Fatalf("the answer's subprotocol is %q", got)
	}
	for name, values := range res.Header {
		if strings.Contains(strings.Join(values, " "), token) {
			t.Fatalf("the token is echoed in %s", name)
		}
	}
	return conn
}

func read(t *testing.T, conn *websocket.Conn) (int, []byte) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	typ, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return typ, data
}

// TestTerminalView: a viewer sees the scrollback and what follows, and
// nothing a viewer sends reaches the sandbox.
func TestTerminalView(t *testing.T) {
	w := newWorld(t)
	_, _ = w.terminal.Write([]byte("$ make test\nok\n"))
	conn := w.browser(t, "vw_term", w.token(t, "vw_term", "terminal_pty", time.Minute))
	if c := <-w.dialled; c.View != "vw_term" || c.Sandbox != "sandbox-1" || c.Kind != "terminal_pty" {
		t.Fatalf("dialled %+v", c)
	}
	if typ, data := read(t, conn); typ != websocket.TextMessage || string(data) != `{"cols":120,"rows":40,"type":"resize"}` {
		t.Fatalf("first frame: %d %s", typ, data)
	}
	if typ, data := read(t, conn); typ != websocket.BinaryMessage || string(data) != "$ make test\r\nok\r\n" {
		t.Fatalf("scrollback: %d %q", typ, data)
	}
	// Input, a resize, anything: none of it goes anywhere.
	for _, frame := range []struct {
		typ  int
		data string
	}{
		{websocket.BinaryMessage, "rm -rf /\n"},
		{websocket.TextMessage, `{"type":"resize","cols":10,"rows":5}`},
		{websocket.BinaryMessage, "\x03"},
	} {
		if err := conn.WriteMessage(frame.typ, []byte(frame.data)); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = w.terminal.Write([]byte("more\n"))
	if typ, data := read(t, conn); typ != websocket.BinaryMessage || string(data) != "more\r\n" {
		t.Fatalf("live output: %d %q", typ, data)
	}
	if w.terminal.Cols != 120 || w.terminal.Rows != 40 {
		t.Fatalf("the terminal was resized to %dx%d", w.terminal.Cols, w.terminal.Rows)
	}
	// A second viewer is its own connection, with the whole scrollback.
	second := w.browser(t, "vw_term", w.token(t, "vw_term", "terminal_pty", time.Minute))
	read(t, second)
	if _, data := read(t, second); string(data) != "$ make test\r\nok\r\nmore\r\n" {
		t.Fatalf("the second viewer's scrollback: %q", data)
	}
}

// TestVNCView: the handshake and update requests reach the VNC server;
// keys, the pointer and the clipboard do not.
func TestVNCView(t *testing.T) {
	w := newWorld(t)
	conn := w.browser(t, "vw_screen", w.token(t, "vw_screen", "vnc", time.Minute))
	if typ, data := read(t, conn); typ != websocket.BinaryMessage || string(data) != "RFB 003.008\n" {
		t.Fatalf("greeting: %d %q", typ, data)
	}
	send := func(typ int, data []byte) {
		t.Helper()
		if err := conn.WriteMessage(typ, data); err != nil {
			t.Fatal(err)
		}
	}
	send(websocket.BinaryMessage, rfbHello)
	send(websocket.BinaryMessage, cat(pixelFormat, encodings))
	send(websocket.BinaryMessage, keyEvent)
	send(websocket.BinaryMessage, cat(pointerEvent, cutText[:5]))
	send(websocket.BinaryMessage, cat(cutText[5:], qemuKey, desktopSize))
	// Text frames have no place in RFB and are not passed on.
	send(websocket.TextMessage, keyEvent)
	send(websocket.BinaryMessage, updateReq)
	if _, data := read(t, conn); string(data) != "update" {
		t.Fatalf("after the update request: %q", data)
	}
	want := cat(rfbHello, pixelFormat, encodings, updateReq)
	if got := w.vnc.received(); !bytes.Equal(got, want) {
		t.Fatalf("the VNC server received\n %x\nwant\n %x", got, want)
	}

	// Something that cannot be measured ends the connection, and nothing
	// after it gets through.
	send(websocket.BinaryMessage, []byte{99, 0, 0, 0})
	send(websocket.BinaryMessage, keyEvent)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, _, err := conn.ReadMessage()
	if ce, ok := err.(*websocket.CloseError); !ok || ce.Code != websocket.ClosePolicyViolation {
		t.Fatalf("after an unknown message: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	if got := w.vnc.received(); !bytes.Equal(got, want) {
		t.Fatalf("after the connection was ended the VNC server had %x", got)
	}
}

// TestWhoMayWatch: the token decides, and only where a token belongs.
func TestWhoMayWatch(t *testing.T) {
	w := newWorld(t)
	good := w.token(t, "vw_term", "terminal_pty", time.Minute)
	other, _, _ := viewtoken.Generate()
	otherKey, _ := viewtoken.ParsePrivateKey(other)
	forged, _, _ := viewtoken.NewSigner(otherKey).Sign(viewtoken.Claims{View: "vw_term", Session: "s1", Kind: "terminal_pty", Sandbox: "sandbox-1"}, time.Now(), time.Minute)
	strange, _, _ := w.signer.Sign(viewtoken.Claims{View: "vw_term", Session: "s1", Kind: "webrtc", Sandbox: "sandbox-1"}, time.Now(), time.Minute)

	try := func(view string, protocols []string, header http.Header, query string) (int, *websocket.Conn) {
		t.Helper()
		d := websocket.Dialer{Subprotocols: protocols}
		conn, res, err := d.Dial(w.url(view)+query, header)
		if err == nil {
			t.Cleanup(func() { conn.Close() })
			return res.StatusCode, conn
		}
		if res == nil {
			t.Fatalf("connect: %v", err)
		}
		io.Copy(io.Discard, res.Body)
		return res.StatusCode, nil
	}
	for name, c := range map[string]struct {
		view      string
		protocols []string
		header    http.Header
		query     string
	}{
		"no token":                       {view: "vw_term", protocols: []string{Subprotocol}},
		"a token in the query string":    {view: "vw_term", protocols: []string{Subprotocol}, query: "?token=" + good},
		"a token for another view":       {view: "vw_other", protocols: []string{Subprotocol, "bearer." + good}},
		"an expired token":               {view: "vw_term", protocols: []string{Subprotocol, "bearer." + w.token(t, "vw_term", "terminal_pty", -time.Second)}},
		"a token signed by someone else": {view: "vw_term", protocols: []string{Subprotocol, "bearer." + forged}},
		"a kind of view not served":      {view: "vw_term", protocols: []string{Subprotocol, "bearer." + strange}},
		"the API's token":                {view: "vw_term", header: http.Header{"Authorization": {"Bearer test-token"}}},
	} {
		if code, _ := try(c.view, c.protocols, c.header, c.query); code != http.StatusUnauthorized {
			t.Errorf("%s: answered %d", name, code)
		}
	}
	select {
	case c := <-w.dialled:
		t.Fatalf("a refused viewer reached the sandbox: %+v", c)
	default:
	}

	// A client that is not a browser may use the Authorization header.
	code, conn := try("vw_term", nil, http.Header{"Authorization": {"Bearer " + good}}, "")
	if code != http.StatusSwitchingProtocols {
		t.Fatalf("with an Authorization header: %d", code)
	}
	if typ, _ := read(t, conn); typ != websocket.TextMessage {
		t.Fatalf("first frame is of type %d", typ)
	}
	<-w.dialled

	// A sandbox that is not there is a bad gateway, not a hang.
	gone, _, _ := w.signer.Sign(viewtoken.Claims{View: "vw_term", Session: "s1", Kind: "terminal_pty", Sandbox: "sandbox-2"}, time.Now(), time.Minute)
	if code, _ := try("vw_term", []string{Subprotocol, "bearer." + gone}, nil, ""); code != http.StatusBadGateway {
		t.Errorf("a missing sandbox answered %d", code)
	}
	// A sandbox name that is not a name goes nowhere.
	odd, _, _ := w.signer.Sign(viewtoken.Claims{View: "vw_term", Session: "s1", Kind: "terminal_pty", Sandbox: "evil.example.com"}, time.Now(), time.Minute)
	if code, _ := try("vw_term", []string{Subprotocol, "bearer." + odd}, nil, ""); code != http.StatusBadGateway {
		t.Errorf("an odd sandbox name answered %d", code)
	}
	// Plain HTTP with a good token is told what this is.
	req, _ := http.NewRequest(http.MethodGet, w.proxy.URL+PathPrefix+"vw_term", nil)
	req.Header.Set("Authorization", "Bearer "+good)
	res, err := http.DefaultClient.Do(req)
	if err != nil || res.StatusCode != http.StatusUpgradeRequired {
		t.Errorf("plain HTTP: %v %v", res, err)
	}
	if res, err := http.Get(w.proxy.URL + "/healthz"); err != nil || res.StatusCode != http.StatusNoContent {
		t.Errorf("healthz: %v %v", res, err)
	}
}

// TestViewerLimit: the proxy serves a bounded number of viewers.
func TestViewerLimit(t *testing.T) {
	w := newWorld(t)
	entered, release := make(chan struct{}), make(chan struct{})
	w.proxy.Config.Handler = (&Proxy{
		Verifier: viewtoken.NewVerifier(w.signer.Public()), MaxViewers: 1,
		Dial: func(ctx context.Context, _ viewtoken.Claims) (*websocket.Conn, error) {
			close(entered)
			<-release
			return nil, context.Canceled
		},
	}).Handler()
	d := websocket.Dialer{Subprotocols: []string{Subprotocol, "bearer." + w.token(t, "v", "terminal_pty", time.Minute)}}
	// The first viewer holds its place while its sandbox is being dialled.
	first := make(chan struct{})
	go func() {
		defer close(first)
		_, _, _ = d.Dial(w.url("v"), nil)
	}()
	<-entered
	_, res, err := d.Dial(w.url("v"), nil)
	if err == nil || res == nil || res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("a viewer over the limit: %v %v", res, err)
	}
	close(release)
	<-first
}

// TestDialRefusesAKindItDoesNotServe: the kind is part of the path dialled,
// so Dial takes only the kinds there are, whoever calls it.
func TestDialRefusesAKindItDoesNotServe(t *testing.T) {
	asked := make(chan string, 4)
	router := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		asked <- r.URL.Path
		http.Error(rw, "no", http.StatusBadGateway)
	}))
	defer router.Close()
	u := Upstream{Router: "ws" + strings.TrimPrefix(router.URL, "http"), Namespace: "agent-sandboxes", Port: 8001}
	for _, kind := range []string{"", "webrtc", "../healthz", "vnc/../../admin", "vnc?x=1"} {
		if _, err := u.Dial(context.Background(), viewtoken.Claims{Sandbox: "sandbox-1", Kind: kind}); err == nil || !strings.Contains(err.Error(), "kind of view") {
			t.Errorf("kind %q: %v", kind, err)
		}
	}
	select {
	case path := <-asked:
		t.Fatalf("the router was asked for %s", path)
	default:
	}
	if _, err := u.Dial(context.Background(), viewtoken.Claims{Sandbox: "sandbox-1", Kind: "vnc"}); err == nil || <-asked != "/views/vnc" {
		t.Fatalf("a kind that is served was not dialled: %v", err)
	}
}

// TestAViewerThatIsGoneGivesUpItsPlace: a viewer that answers no ping is
// dropped and its place freed; one that is there stays.
func TestAViewerThatIsGoneGivesUpItsPlace(t *testing.T) {
	sandbox := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(rw, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer sandbox.Close()
	private, _, _ := viewtoken.Generate()
	key, _ := viewtoken.ParsePrivateKey(private)
	signer := viewtoken.NewSigner(key)
	p := &Proxy{Verifier: viewtoken.NewVerifier(signer.Public()), MaxViewers: 1, PingEvery: 50 * time.Millisecond,
		Dial: func(ctx context.Context, _ viewtoken.Claims) (*websocket.Conn, error) {
			conn, _, err := websocket.DefaultDialer.DialContext(ctx, "ws"+strings.TrimPrefix(sandbox.URL, "http"), nil)
			return conn, err
		}}
	proxy := httptest.NewServer(p.Handler())
	defer func() {
		proxy.CloseClientConnections()
		proxy.Close()
	}()
	token, _, _ := signer.Sign(viewtoken.Claims{View: "v", Session: "s1", Kind: "terminal_pty", Sandbox: "sandbox-1"}, time.Now(), time.Minute)
	dial := func() (*websocket.Conn, error) {
		d := websocket.Dialer{Subprotocols: []string{Subprotocol, "bearer." + token}}
		conn, _, err := d.Dial("ws"+strings.TrimPrefix(proxy.URL, "http")+PathPrefix+"v", nil)
		return conn, err
	}

	// A viewer that reads, and so answers pings, is kept well past the
	// time a silent one is given.
	there, err := dial()
	if err != nil {
		t.Fatal(err)
	}
	gone := make(chan error, 1)
	go func() {
		_, _, err := there.ReadMessage()
		gone <- err
	}()
	select {
	case err := <-gone:
		t.Fatalf("a viewer that answers pings was dropped: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	there.Close()
	<-gone
	waitFor := func(what string, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}
	waitFor("the first viewer's place", func() bool { return p.viewers.Load() == 0 })

	// One that never reads answers nothing: its connection is still open
	// as far as TCP goes, as a viewer's is whose network went away.
	silent, err := dial()
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	if p.viewers.Load() != 1 {
		t.Fatalf("%d viewers", p.viewers.Load())
	}
	waitFor("the silent viewer's place", func() bool { return p.viewers.Load() == 0 })
	if again, err := dial(); err != nil {
		t.Fatalf("the place was not given to the next viewer: %v", err)
	} else {
		again.Close()
	}
}
