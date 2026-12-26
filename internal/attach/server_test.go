package attach_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/acplink"
	"github.com/b0bby31/tars/internal/attach"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/internal/relay"
	"github.com/b0bby31/tars/pkg/agui"
)

const roleHarness = "attach-test-harness"

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == roleHarness {
		_ = fakeharness.Run(context.Background(), fakeharness.Options{In: os.Stdin, Out: os.Stdout, Log: os.Stderr})
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// backend is one session's worth of attach.Backend.
type backend struct {
	dir string
	// claimed, when set, is what Session waits for.
	claimed chan struct{}
	// waited receives how each wait in Session ended.
	waited chan error
	// auth, when set, may refuse a credential.
	auth func() error
}

func (b *backend) Authenticate(*http.Request) (attach.Identity, error) {
	if b.auth != nil {
		if err := b.auth(); err != nil {
			return "", err
		}
	}
	return "pod-1", nil
}

func (b *backend) Session(ctx context.Context, _ attach.Identity) (string, error) {
	if b.claimed == nil {
		return "session-1", nil
	}
	select {
	case <-b.claimed:
		return "session-1", nil
	case <-ctx.Done():
		b.waited <- ctx.Err()
		return "", ctx.Err()
	}
}

func (b *backend) Setup(context.Context, string) (attach.Setup, error) {
	return attach.Setup{ACP: acplink.Setup{Cwd: b.dir, ClientVersion: "test"}}, nil
}

func readFrame(t *testing.T, ws *websocket.Conn) relay.Frame {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(10 * time.Second))
	var f relay.Frame
	if err := ws.ReadJSON(&f); err != nil {
		t.Fatalf("read from the relay: %v", err)
	}
	return f
}

// TestReattachDuringStartup: the replica that started a session's harness
// dies after it asked for the ACP session and before it stored anything. The
// relay comes back, to this server, with the answers it kept. The server
// must get a session of its own out of the harness without waiting for
// answers the relay has already sent, and the control-plane token the
// harness ends up with must be the one minted last: the only one the
// session's row vouches for.
func TestReattachDuringStartup(t *testing.T) {
	// The control plane, as far as a harness sees it: a tool that says
	// which token it was called with.
	var mu sync.Mutex
	var presented []string
	control := mcp.NewServer(&mcp.Implementation{Name: "control", Version: "0"}, nil)
	mcp.AddTool(control, &mcp.Tool{Name: "whoami", Description: "says hello"}, func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "hello"}}}, nil, nil
	})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return control }, &mcp.StreamableHTTPOptions{Stateless: true})
	controlPlane := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		presented = append(presented, r.Header.Get("Authorization"))
		mu.Unlock()
		handler.ServeHTTP(w, r)
	}))
	defer controlPlane.Close()
	server := func(token string) acp.MCPServer {
		return acp.MCPServer{Type: "http", Name: "control", URL: controlPlane.URL, Headers: []acp.NameValue{{Name: "Authorization", Value: "Bearer " + token}}}
	}

	// Minting a token replaces the one before, as the engine's does.
	var minted atomic.Int64
	links := make(chan engine.Link, 1)
	failed := make(chan error, 1)
	srv := &attach.Server{
		Backend: &backend{dir: t.TempDir()},
		Servers: func(context.Context, string) ([]acp.MCPServer, error) {
			return []acp.MCPServer{server(fmt.Sprintf("token-%d", minted.Add(1)))}, nil
		},
		Attach:       func(_ context.Context, _ string, link engine.Link) error { links <- link; return nil },
		Resume:       func(context.Context, string) (engine.Checkpoint, error) { return engine.Checkpoint{}, nil },
		Failed:       func(_ string, err error) { failed <- err },
		SetupTimeout: 10 * time.Second,
	}
	// The relay's first connection goes to the replica that dies, which the
	// test plays by hand; every later one to the server.
	first := make(chan *websocket.Conn, 1)
	var connections atomic.Int64
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if connections.Add(1) > 1 {
			srv.ServeHTTP(w, r)
			return
		}
		if ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil); err == nil {
			first <- ws
		}
	}))
	defer front.Close()

	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() {
		stopped <- (&relay.Runner{
			URL: "ws" + strings.TrimPrefix(front.URL, "http"), Token: func() (string, error) { return "pod-1", nil },
			Harness: []string{self, roleHarness}, Dir: t.TempDir(), Reconnect: 20 * time.Second,
		}).Run(ctx)
	}()
	defer func() {
		cancel()
		<-stopped
	}()

	// The first replica: it starts the harness, initializes it and asks for
	// a session, with the token it minted, as a replica of any version does.
	ws := <-first
	if hello := readFrame(t, ws); hello.Started || hello.LastAckedSeq == nil {
		t.Fatalf("first hello: %+v", hello)
	}
	zero := int64(0)
	say := func(f relay.Frame) {
		t.Helper()
		if err := ws.WriteJSON(f); err != nil {
			t.Fatal(err)
		}
	}
	say(relay.Frame{LastAckedSeq: &zero})
	say(relay.Frame{Start: &relay.Start{}})
	say(relay.Frame{Payload: json.RawMessage(`{"jsonrpc":"2.0","id":"tars-initialize","method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}`)})
	old, _ := json.Marshal(acp.SessionRequest{Cwd: "/elsewhere", MCPServers: []acp.MCPServer{server(fmt.Sprintf("token-%d", minted.Add(1)))}})
	say(relay.Frame{Payload: json.RawMessage(`{"jsonrpc":"2.0","id":"tars-session-new","method":"session/new","params":` + string(old) + `}`)})
	for seq := int64(1); seq <= 2; seq++ {
		if f := readFrame(t, ws); f.Seq != seq {
			t.Fatalf("the harness's answer %d came as %+v", seq, f)
		}
	}
	// It has both answers and dies before it stores the session's link.
	_ = ws.UnderlyingConn().Close()

	var link engine.Link
	select {
	case link = <-links:
	case err := <-failed:
		t.Fatalf("the session failed to start: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("the server did not get a link out of the relay that came back")
	}
	defer link.Close()
	if at := link.Checkpoint(); at.Seq < 3 || at.Resumed {
		t.Fatalf("the link starts at %+v; the harness's answers to the first replica are 1 and 2", at)
	}

	// The harness calls the control plane with the token it was given.
	script := fakeharness.Script{Steps: []fakeharness.Step{{CallTool: &fakeharness.MCPCall{ID: "c1", Server: "control", Tool: "whoami"}}}}
	msg := agui.Message{ID: "m1", Role: "user", Content: agui.Text(script.Prompt(""))}
	if err := link.StartTurn(context.Background(), engine.Turn{RunID: "r1", Messages: []agui.Message{msg}}); err != nil {
		t.Fatal(err)
	}
	var result string
	for end := false; !end; {
		select {
		case sig := <-link.Signals():
			if sig.Err != nil {
				t.Fatalf("the link failed: %v", sig.Err)
			}
			for _, ev := range sig.Events {
				if ev.Type == agui.EventTypeToolCallResult {
					result, _ = agui.TextOf(ev.Content)
				}
			}
			link.Ack(sig.Seq)
			end = sig.End != nil
		case <-time.After(15 * time.Second):
			t.Fatal("the turn did not end")
		}
	}
	mu.Lock()
	defer mu.Unlock()
	want := fmt.Sprintf("Bearer token-%d", minted.Load())
	if result != "hello" || len(presented) == 0 {
		t.Fatalf("the harness's call to the control plane returned %q", result)
	}
	for _, got := range presented {
		if got != want {
			t.Fatalf("the harness called the control plane with %q; the token minted last is %q", got, want)
		}
	}
}

// TestWarmRelayThatLeaves: a relay that waits for its sandbox to be claimed
// is read from meanwhile, so that its going away is noticed when it happens
// and not when a ping finally fails.
func TestWarmRelayThatLeaves(t *testing.T) {
	for name, leave := range map[string]func(*websocket.Conn){
		"closing": func(ws *websocket.Conn) {
			_ = ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, ""), time.Now().Add(time.Second))
		},
		"vanishing": func(ws *websocket.Conn) { _ = ws.UnderlyingConn().Close() },
	} {
		t.Run(name, func(t *testing.T) {
			b := &backend{claimed: make(chan struct{}), waited: make(chan error, 1)}
			srv := httptest.NewServer(&attach.Server{Backend: b})
			defer srv.Close()
			ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer ws.Close()
			zero := int64(0)
			if err := ws.WriteJSON(relay.Frame{V: relay.Version, LastAckedSeq: &zero}); err != nil {
				t.Fatal(err)
			}
			if f := readFrame(t, ws); f.LastAckedSeq == nil {
				t.Fatalf("a fresh relay was told %+v", f)
			}
			time.Sleep(100 * time.Millisecond) // the server waits for the claim
			leave(ws)
			select {
			case <-b.waited:
			case <-time.After(5 * time.Second):
				t.Fatal("the server went on waiting for a relay that had left")
			}
		})
	}
}

// TestCredentialThatCannotBeChecked: a relay comes back while the backend
// cannot check who it is. That is no refusal, which would end the relay and
// its harness with it: the relay is told to come back, and does.
func TestCredentialThatCannotBeChecked(t *testing.T) {
	var outage atomic.Bool
	b := &backend{claimed: make(chan struct{}), waited: make(chan error, 1)}
	var checks atomic.Int64
	taken := make(chan struct{}, 1)
	b.auth = func() error {
		checks.Add(1)
		if outage.Load() {
			return fmt.Errorf("%w: the token's pod: the API server is restarting", attach.ErrUnavailable)
		}
		taken <- struct{}{}
		return nil
	}
	srv := &attach.Server{Backend: b}
	// The relay's first connection is to a replica that sends it away; the
	// later ones reach the server.
	first := make(chan *websocket.Conn, 1)
	var connections atomic.Int64
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if connections.Add(1) > 1 {
			srv.ServeHTTP(w, r)
			return
		}
		if ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil); err == nil {
			first <- ws
		}
	}))
	defer front.Close()

	ctx, cancel := context.WithCancel(context.Background())
	var left error
	done := make(chan struct{})
	r := &relay.Runner{
		URL: "ws" + strings.TrimPrefix(front.URL, "http"), Token: func() (string, error) { return "t", nil },
		Harness: []string{"cat"}, Dir: t.TempDir(), Reconnect: 30 * time.Second,
	}
	go func() {
		left = r.Run(ctx)
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()
	var ws *websocket.Conn
	select {
	case ws = <-first:
	case <-time.After(10 * time.Second):
		t.Fatal("the relay did not connect")
	}
	defer ws.Close()
	readFrame(t, ws)
	zero := int64(0)
	if err := ws.WriteJSON(relay.Frame{LastAckedSeq: &zero}); err != nil {
		t.Fatal(err)
	}
	// The outage begins, and the relay's connection is lost in it.
	outage.Store(true)
	_ = ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(relay.CloseRetry, "restarting"), time.Now().Add(time.Second))
	deadline := time.Now().Add(10 * time.Second)
	for checks.Load() < 2 {
		select {
		case <-done:
			t.Fatalf("the relay gave up when its credential could not be checked: %v", left)
		case <-time.After(20 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatal("the relay did not come back")
		}
	}
	// What it was told: to come back, not that it is refused.
	req := httptest.NewRequest(http.MethodGet, "/internal/acp/attach", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
		t.Errorf("answered %d (Retry-After %q), want 503 and when to come back", rec.Code, rec.Header().Get("Retry-After"))
	}
	// An identity that was checked and found wanting is still refused.
	other := &attach.Server{Backend: &backend{auth: func() error { return errors.New("the token was not accepted") }}}
	rec = httptest.NewRecorder()
	other.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("a refused credential answered %d", rec.Code)
	}

	// The outage ends: the same relay is taken in.
	outage.Store(false)
	select {
	case <-taken:
	case <-done:
		t.Fatalf("the relay gave up: %v", left)
	case <-time.After(15 * time.Second):
		t.Fatal("the relay did not come back after the outage")
	}
	select {
	case <-done:
		t.Fatalf("the relay left: %v", left)
	case <-time.After(200 * time.Millisecond):
	}
}
