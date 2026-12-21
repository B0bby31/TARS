package hands

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// TestTerminalShowsCommands: what run_command runs and prints is what the
// terminal view shows, and the tool's own result is unchanged.
func TestTerminalShowsCommands(t *testing.T) {
	ws := filepath.Join(t.TempDir(), "workspace")
	cfg := Config{WorkspaceRoot: ws, RepoDir: ws, CommandTimeoutSeconds: 30, MaxOutputBytes: 65536}
	tools, err := NewTools(cfg)
	if err != nil {
		t.Fatal(err)
	}
	tools.Terminal = NewTerminal()
	srv := httptest.NewServer((&Views{Terminal: tools.Terminal}).Handler())
	defer srv.Close()

	if _, err := tools.RunCommand(context.Background(), "echo before", "", nil); err != nil {
		t.Fatal(err)
	}
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/views/terminal_pty", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	next := func() (int, string) {
		t.Helper()
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		typ, data, err := conn.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		return typ, string(data)
	}
	if typ, data := next(); typ != websocket.TextMessage || data != `{"cols":120,"rows":40,"type":"resize"}` {
		t.Fatalf("first frame: %d %s", typ, data)
	}
	if typ, data := next(); typ != websocket.BinaryMessage || data != "$ echo before\r\nbefore\r\n" {
		t.Fatalf("scrollback: %d %q", typ, data)
	}
	// What a viewer types goes nowhere, even straight at Hands.
	_ = conn.WriteMessage(websocket.BinaryMessage, []byte("touch pwned\n"))

	res, err := tools.RunCommand(context.Background(), "echo out; echo err >&2; exit 3", "", nil)
	if err != nil || res.ExitCode != 3 || res.Stdout != "out\n" || res.Stderr != "err\n" {
		t.Fatalf("run_command = %+v, %v", res, err)
	}
	var live string
	for !strings.Contains(live, "out\r\n") || !strings.Contains(live, "err\r\n") {
		_, data := next()
		live += data
	}
	if !strings.HasPrefix(live, "$ echo out; echo err >&2; exit 3\r\n") {
		t.Fatalf("live output: %q", live)
	}
	if out, _ := tools.ListFiles(".", nil); strings.Contains(strings.Join(out, " "), "pwned") {
		t.Fatalf("a viewer's input ran: %v", out)
	}
	// There is no screen here to watch.
	if _, res, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/views/vnc", nil); err == nil || res.StatusCode != 404 {
		t.Fatalf("a screen without a desktop: %v %v", res, err)
	}
}

// TestTerminalBounds: the scrollback is bounded, and a viewer that does not
// read is dropped instead of holding commands up.
func TestTerminalBounds(t *testing.T) {
	term := NewTerminal()
	_, live, stop := term.watch()
	defer stop()
	line := []byte(strings.Repeat("x", 1023) + "\n")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ {
			_, _ = term.Write(line)
		}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("a viewer that does not read held the terminal up")
	}
	n := 0
	for range live {
		n++
	}
	if n == 0 || n >= 1000 {
		t.Fatalf("the slow viewer was sent %d writes before it was dropped", n)
	}
	scrollback, _, stop2 := term.watch()
	defer stop2()
	if len(scrollback) != terminalScrollback || !strings.HasSuffix(string(scrollback), "x\r\n") {
		t.Fatalf("scrollback is %d bytes", len(scrollback))
	}
	var none *Terminal
	if n, err := none.Write([]byte("x")); n != 1 || err != nil {
		t.Fatalf("writing to no terminal: %d, %v", n, err)
	}
}

func TestDesktopSize(t *testing.T) {
	if w, h, err := (Desktop{Geometry: "1280x800"}).Size(); err != nil || w != 1280 || h != 800 {
		t.Fatalf("1280x800: %d %d %v", w, h, err)
	}
	for _, bad := range []string{"", "1280", "axb", "10x10", "99999x800", "1280x800; rm -rf /"} {
		if _, _, err := (Desktop{Geometry: bad}).Size(); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}
