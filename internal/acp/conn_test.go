package acp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

// pipe is a Transport a test feeds and reads.
type pipe struct {
	in   chan json.RawMessage
	out  chan json.RawMessage
	send func(json.RawMessage) error // replaces Send when set
}

func newPipe() *pipe {
	return &pipe{in: make(chan json.RawMessage, 16), out: make(chan json.RawMessage, 16)}
}

func (p *pipe) Send(msg json.RawMessage) error {
	if p.send != nil {
		return p.send(msg)
	}
	p.out <- msg
	return nil
}

func (p *pipe) Recv() (json.RawMessage, error) {
	msg, ok := <-p.in
	if !ok {
		return nil, io.EOF
	}
	return msg, nil
}

func (p *pipe) Close() error { return nil }

// sent returns the next message the connection wrote.
func (p *pipe) sent(t *testing.T) message {
	t.Helper()
	select {
	case raw := <-p.out:
		var msg message
		if err := json.Unmarshal(raw, &msg); err != nil {
			t.Fatalf("the connection wrote %s: %v", raw, err)
		}
		return msg
	case <-time.After(5 * time.Second):
		t.Fatal("the connection wrote nothing")
		return message{}
	}
}

// heard records what a connection passed to its handler.
type heard struct {
	requests, notifications chan string
}

func (h heard) Request(_ json.RawMessage, method string, _ json.RawMessage) { h.requests <- method }
func (h heard) Notification(method string, _ json.RawMessage)               { h.notifications <- method }

// TestRefusesWhatIsNotJSONRPC: what is not a JSON-RPC 2.0 message is answered
// as the specification asks and never reaches the handler.
func TestRefusesWhatIsNotJSONRPC(t *testing.T) {
	p := newPipe()
	h := heard{requests: make(chan string, 8), notifications: make(chan string, 8)}
	c := NewConn(p, h)
	go c.Run()
	defer close(p.in)

	for _, tc := range []struct {
		name, in string
		code     int
		id       string
	}{
		{"not JSON", `{"jsonrpc":"2.0",`, CodeParseError, "null"},
		{"not an object", `[1,2]`, CodeInvalidRequest, "null"},
		{"no version", `{"id":4,"method":"session/request_permission"}`, CodeInvalidRequest, "4"},
		{"another version", `{"jsonrpc":"1.0","method":"session/update"}`, CodeInvalidRequest, "null"},
		{"a request under null", `{"jsonrpc":"2.0","id":null,"method":"session/request_permission"}`, CodeInvalidRequest, "null"},
	} {
		p.in <- json.RawMessage(tc.in)
		got := p.sent(t)
		if got.Error == nil || got.Error.Code != tc.code || string(got.ID) != tc.id {
			t.Errorf("%s: answered %+v (id %s), want code %d under id %s", tc.name, got.Error, got.ID, tc.code, tc.id)
		}
	}
	// An answer is never answered, and what is well formed still arrives.
	p.in <- json.RawMessage(`{"id":9,"result":{}}`)
	p.in <- json.RawMessage(`{"jsonrpc":"2.0","method":"session/update"}`)
	p.in <- json.RawMessage(`{"jsonrpc":"2.0","id":"a","method":"session/request_permission"}`)
	if got := <-h.notifications; got != "session/update" {
		t.Fatalf("notification %q", got)
	}
	if got := <-h.requests; got != "session/request_permission" {
		t.Fatalf("request %q", got)
	}
	select {
	case raw := <-p.out:
		t.Fatalf("the connection also wrote %s", raw)
	case method := <-h.requests:
		t.Fatalf("a refused request reached the handler: %s", method)
	case method := <-h.notifications:
		t.Fatalf("a refused notification reached the handler: %s", method)
	case <-time.After(50 * time.Millisecond):
	}
}

func waiting(c *Conn) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending)
}

// TestCallForgetsWhatItGaveUpOn: a call whose context ends leaves nothing
// waiting for its answer.
func TestCallForgetsWhatItGaveUpOn(t *testing.T) {
	p := newPipe()
	c := NewConn(p, heard{})
	go c.Run()
	defer close(p.in)
	for _, id := range []string{"", "fixed"} {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		err := c.CallAs(ctx, id, "initialize", nil, nil)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the call returned %v", err)
		}
		if n := waiting(c); n != 0 {
			t.Fatalf("%d requests still wait for an answer", n)
		}
	}
}

// TestGoFailsOnce: when the connection ends while a request is being sent,
// the request fails through done or through Go's error, not both.
func TestGoFailsOnce(t *testing.T) {
	p := newPipe()
	c := NewConn(p, heard{})
	ran := make(chan error, 1)
	// The transport breaks under the request: by the time Send returns, Run
	// has ended and told everything that was waiting.
	p.send = func(json.RawMessage) error {
		close(p.in)
		<-ran
		return errors.New("broken pipe")
	}
	go func() {
		err := c.Run()
		ran <- err
		ran <- err
	}()
	calls := make(chan error, 2)
	err := c.Go("session/prompt", nil, func(_ json.RawMessage, err error) { calls <- err })
	<-ran
	select {
	case got := <-calls:
		if !errors.Is(got, ErrClosed) {
			t.Fatalf("done was told %v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("done was never called")
	}
	if err != nil {
		t.Fatalf("Go also failed, with %v", err)
	}
	if err := c.Go("session/prompt", nil, func(json.RawMessage, error) { t.Error("done called for a request never made") }); !errors.Is(err, ErrClosed) {
		t.Fatalf("a request on a closed connection returned %v", err)
	}
}

// TestWireShapes: the members ACP requires are written even when empty.
func TestWireShapes(t *testing.T) {
	shape := func(v any) string {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	if got := shape(Implementation{Name: "tars"}); got != `{"name":"tars","version":""}` {
		t.Errorf("implementation: %s", got)
	}
	for _, typ := range []string{"", "stdio"} {
		got := shape(MCPServer{Type: typ, Name: "result", Command: "/bin/tool"})
		if got != `{"name":"result","command":"/bin/tool","args":[],"env":[]}` {
			t.Errorf("stdio server of type %q: %s", typ, got)
		}
	}
	if got := shape(MCPServer{Type: "http", Name: "hands", URL: "http://localhost/mcp"}); got != `{"type":"http","name":"hands","url":"http://localhost/mcp","headers":[]}` {
		t.Errorf("http server: %s", got)
	}
	for _, typ := range []string{"image", "audio"} {
		if got := shape(ContentBlock{Type: typ, Data: "AAAA"}); !strings.Contains(got, `"mimeType":""`) {
			t.Errorf("%s block: %s", typ, got)
		}
	}
	if got := shape(TextBlock("hi")); got != `{"type":"text","text":"hi"}` {
		t.Errorf("text block: %s", got)
	}
	if got := shape(&ToolCallContent{Type: "content", Content: &ContentBlock{Type: "image", Data: "AAAA", MimeType: "image/png"}}); !strings.Contains(got, `"mimeType":"image/png"`) {
		t.Errorf("image in a tool call: %s", got)
	}
}
