package streamproxy

import (
	"encoding/binary"
	"os"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/b0bby31/tars/internal/viewtoken"
)

// rfbClient is as much of a VNC viewer as it takes to watch and to try
// typing.
type rfbClient struct {
	t    *testing.T
	conn *websocket.Conn
	buf  []byte
}

func (c *rfbClient) read(n int) []byte {
	c.t.Helper()
	for len(c.buf) < n {
		_ = c.conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			c.t.Fatalf("read: %v", err)
		}
		c.buf = append(c.buf, data...)
	}
	out := c.buf[:n]
	c.buf = c.buf[n:]
	return out
}

func (c *rfbClient) send(data []byte) {
	c.t.Helper()
	if err := c.conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
		c.t.Fatalf("write: %v", err)
	}
}

// handshake goes as far as the server's description of its screen.
func (c *rfbClient) handshake() (width, height int) {
	c.t.Helper()
	if v := string(c.read(12)); v != "RFB 003.008\n" {
		c.t.Fatalf("the server speaks %q", v)
	}
	c.send([]byte("RFB 003.008\n"))
	types := c.read(int(c.read(1)[0]))
	if len(types) != 1 || types[0] != 1 {
		c.t.Fatalf("security types %v, want only None", types)
	}
	c.send([]byte{1})
	if result := binary.BigEndian.Uint32(c.read(4)); result != 0 {
		c.t.Fatalf("security result %d", result)
	}
	c.send([]byte{1}) // shared
	init := c.read(24)
	c.read(int(binary.BigEndian.Uint32(init[20:24]))) // the desktop's name
	return int(binary.BigEndian.Uint16(init[0:2])), int(binary.BigEndian.Uint16(init[2:4]))
}

// typeLine presses and releases the keys of text, then Return.
func (c *rfbClient) typeLine(text string) {
	key := func(sym uint32) {
		for _, down := range []byte{1, 0} {
			c.send(cat([]byte{rfbKeyEvent, down, 0, 0}, binary.BigEndian.AppendUint32(nil, sym)))
		}
	}
	for _, r := range text {
		key(uint32(r))
	}
	key(0xff0d)
}

// TestAgainstADesktop watches a real desktop through a real stream proxy,
// and types at it twice: through the proxy, and straight at the sandbox's
// view port. Whoever runs the test has a terminal on that desktop writing
// what is typed to a file, and reads there that only the second arrived.
//
// It runs when TEST_VIEW_STREAM_URL (the proxy), TEST_VIEW_DIRECT_URL (the
// sandbox's view port), TEST_VIEW_SANDBOX (its name) and
// TEST_VIEWER_KEY_FILE (the signing key) are set.
func TestAgainstADesktop(t *testing.T) {
	streamURL, direct := os.Getenv("TEST_VIEW_STREAM_URL"), os.Getenv("TEST_VIEW_DIRECT_URL")
	if streamURL == "" {
		t.Skip("TEST_VIEW_STREAM_URL is not set")
	}
	raw, err := os.ReadFile(os.Getenv("TEST_VIEWER_KEY_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	key, err := viewtoken.ParsePrivateKey(raw)
	if err != nil {
		t.Fatal(err)
	}
	token, _, err := viewtoken.NewSigner(key).Sign(
		viewtoken.Claims{View: "vw_desktop", Session: "s1", Kind: "vnc", Sandbox: os.Getenv("TEST_VIEW_SANDBOX")}, time.Now(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	conn, res, err := (&websocket.Dialer{Subprotocols: []string{Subprotocol, "bearer." + token}}).Dial(streamURL+PathPrefix+"vw_desktop", nil)
	if err != nil {
		t.Fatalf("connect through the proxy: %v (%v)", err, res)
	}
	defer conn.Close()
	viewer := &rfbClient{t: t, conn: conn}
	width, height := viewer.handshake()
	if width != 1280 || height != 800 {
		t.Fatalf("the screen is %dx%d", width, height)
	}
	// A whole frame, asked for and received: the view is being watched.
	viewer.send(cat([]byte{rfbSetEncodings, 0}, be16(1), be32(0)))
	viewer.send(cat([]byte{rfbFramebufferUpdateRequest, 0}, be16(0), be16(0), be16(64), be16(64)))
	header := viewer.read(4)
	if header[0] != 0 || binary.BigEndian.Uint16(header[2:4]) == 0 {
		t.Fatalf("not a framebuffer update: %v", header)
	}
	rect := viewer.read(12)
	if enc := binary.BigEndian.Uint32(rect[8:12]); enc != 0 {
		t.Fatalf("the first rectangle is in encoding %d", enc)
	}
	w, h := int(binary.BigEndian.Uint16(rect[4:6])), int(binary.BigEndian.Uint16(rect[6:8]))
	viewer.read(w * h * 4)
	t.Logf("watched a %dx%d rectangle of a %dx%d screen through the proxy", w, h, width, height)

	// Typed through the proxy: dropped. The connection stays up, which a
	// further update shows.
	viewer.typeLine("through-the-proxy")
	viewer.send(cat([]byte{rfbPointerEvent, 1}, be16(600), be16(400)))
	viewer.send(cat([]byte{rfbFramebufferUpdateRequest, 0}, be16(0), be16(0), be16(8), be16(8)))
	if header := viewer.read(4); header[0] != 0 {
		t.Fatalf("after typing: %v", header)
	}

	if direct == "" {
		return
	}
	// The control: the same keys straight at the sandbox do arrive, so the
	// terminal was listening and it is the proxy that kept them out.
	time.Sleep(500 * time.Millisecond)
	raw2, _, err := websocket.DefaultDialer.Dial(direct+"/views/vnc", nil)
	if err != nil {
		t.Fatalf("connect to the sandbox: %v", err)
	}
	defer raw2.Close()
	insider := &rfbClient{t: t, conn: raw2}
	insider.handshake()
	insider.typeLine("straight-at-the-sandbox")
	time.Sleep(500 * time.Millisecond)
}
