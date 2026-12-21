package acp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
)

// JSON-RPC error codes.
const (
	CodeParseError     = -32700
	CodeInvalidRequest = -32600
	CodeMethodNotFound = -32601
	CodeInvalidParams  = -32602
	CodeInternal       = -32603
)

// Error is a JSON-RPC error object.
type Error struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *Error) Error() string { return fmt.Sprintf("%s (code %d)", e.Message, e.Code) }

// Transport carries whole JSON-RPC messages.
type Transport interface {
	// Send writes one message. It may be called from several goroutines.
	Send(msg json.RawMessage) error
	// Recv returns the next message, or an error once there are no more.
	Recv() (json.RawMessage, error)
	// Close ends the transport and unblocks Recv.
	Close() error
}

// Handler receives what the peer sends on its own initiative. Both methods
// are called from the connection's reading goroutine, in the order the
// messages arrived, and so must not block on the connection.
type Handler interface {
	// Notification handles a message that wants no answer.
	Notification(method string, params json.RawMessage)
	// Request handles a message that must be answered, now or later, with
	// Conn.Respond or Conn.RespondError.
	Request(id json.RawMessage, method string, params json.RawMessage)
}

type message struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *Error          `json:"error,omitempty"`
}

// ErrClosed is what pending calls fail with when the connection ends.
var ErrClosed = errors.New("acp: connection closed")

// Conn is one side of a JSON-RPC connection.
type Conn struct {
	t Transport
	h Handler

	mu      sync.Mutex
	nextID  int64
	pending map[string]func(json.RawMessage, error)
	closed  error
}

// NewConn wraps a transport. Run must be called for anything to arrive.
func NewConn(t Transport, h Handler) *Conn {
	return &Conn{t: t, h: h, pending: map[string]func(json.RawMessage, error){}}
}

// Run reads messages until the transport ends, then fails every pending
// call. It returns why the transport ended.
func (c *Conn) Run() error {
	var err error
	for {
		var raw json.RawMessage
		if raw, err = c.t.Recv(); err != nil {
			break
		}
		var msg message
		if json.Unmarshal(raw, &msg) != nil {
			continue // not ours to answer: there is no id to answer to
		}
		hasID := len(msg.ID) > 0 && string(msg.ID) != "null"
		switch {
		case msg.Method != "" && hasID:
			c.h.Request(msg.ID, msg.Method, msg.Params)
		case msg.Method != "":
			c.h.Notification(msg.Method, msg.Params)
		case hasID:
			c.mu.Lock()
			done := c.pending[string(msg.ID)]
			delete(c.pending, string(msg.ID))
			c.mu.Unlock()
			if done == nil {
				continue
			}
			if msg.Error != nil {
				done(nil, msg.Error)
			} else {
				done(msg.Result, nil)
			}
		}
	}
	if errors.Is(err, io.EOF) {
		err = ErrClosed
	}
	c.mu.Lock()
	c.closed = err
	pending := c.pending
	c.pending = map[string]func(json.RawMessage, error){}
	c.mu.Unlock()
	for _, done := range pending {
		done(nil, err)
	}
	return err
}

// Close ends the connection.
func (c *Conn) Close() error { return c.t.Close() }

func (c *Conn) send(msg message) error {
	msg.JSONRPC = "2.0"
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return c.t.Send(raw)
}

func marshalParams(params any) (json.RawMessage, error) {
	if params == nil {
		return nil, nil
	}
	return json.Marshal(params)
}

// Go sends a request. done is called exactly once, from the reading
// goroutine, with the result or the error; unless Go itself fails.
func (c *Conn) Go(method string, params any, done func(result json.RawMessage, err error)) error {
	c.mu.Lock()
	c.nextID++
	id := strconv.FormatInt(c.nextID, 10)
	c.mu.Unlock()
	return c.goWith(id, method, params, done)
}

// GoAs is Go with an id of the caller's choosing, a string. A request
// repeated under its id is one request to a peer that remembers ids, which
// is how a request survives being sent by two writers.
func (c *Conn) GoAs(id, method string, params any, done func(result json.RawMessage, err error)) error {
	return c.goWith(strconv.Quote(id), method, params, done)
}

// Expect registers done for the answer to a request sent under id by an
// earlier connection to the same peer.
func (c *Conn) Expect(id string, done func(result json.RawMessage, err error)) {
	c.mu.Lock()
	c.pending[strconv.Quote(id)] = done
	c.mu.Unlock()
}

func (c *Conn) goWith(id, method string, params any, done func(result json.RawMessage, err error)) error {
	raw, err := marshalParams(params)
	if err != nil {
		return err
	}
	c.mu.Lock()
	if c.closed != nil {
		c.mu.Unlock()
		return c.closed
	}
	c.pending[id] = done
	c.mu.Unlock()
	if err := c.send(message{ID: json.RawMessage(id), Method: method, Params: raw}); err != nil {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return err
	}
	return nil
}

// Call sends a request and waits for its result, which is decoded into
// result unless that is nil. It must not be called from a Handler.
func (c *Conn) Call(ctx context.Context, method string, params, result any) error {
	return c.CallAs(ctx, "", method, params, result)
}

// CallAs is Call with an id of the caller's choosing; see GoAs.
func (c *Conn) CallAs(ctx context.Context, id, method string, params, result any) error {
	type outcome struct {
		raw json.RawMessage
		err error
	}
	ch := make(chan outcome, 1)
	done := func(raw json.RawMessage, err error) { ch <- outcome{raw, err} }
	var err error
	if id == "" {
		err = c.Go(method, params, done)
	} else {
		err = c.GoAs(id, method, params, done)
	}
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case out := <-ch:
		if out.err != nil {
			return out.err
		}
		if result == nil || len(out.raw) == 0 || string(out.raw) == "null" {
			return nil
		}
		return json.Unmarshal(out.raw, result)
	}
}

// Notify sends a message that wants no answer.
func (c *Conn) Notify(method string, params any) error {
	raw, err := marshalParams(params)
	if err != nil {
		return err
	}
	return c.send(message{Method: method, Params: raw})
}

// Respond answers a request from the peer.
func (c *Conn) Respond(id json.RawMessage, result any) error {
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return c.send(message{ID: id, Result: raw})
}

// RespondError refuses a request from the peer.
func (c *Conn) RespondError(id json.RawMessage, code int, text string) error {
	return c.send(message{ID: id, Error: &Error{Code: code, Message: text}})
}

// lines is a Transport of newline-delimited messages, as a harness speaks on
// its standard streams.
type lines struct {
	r  *bufio.Reader
	wm sync.Mutex
	w  io.Writer
	c  io.Closer
}

// MaxMessage bounds one message on a line transport.
const MaxMessage = 64 << 20

// NewLineTransport reads messages from r and writes them to w, one per line.
// closer, when not nil, is closed by Close.
func NewLineTransport(r io.Reader, w io.Writer, closer io.Closer) Transport {
	return &lines{r: bufio.NewReaderSize(r, 64<<10), w: w, c: closer}
}

func (l *lines) Send(msg json.RawMessage) error {
	l.wm.Lock()
	defer l.wm.Unlock()
	buf := make([]byte, 0, len(msg)+1)
	buf = append(append(buf, msg...), '\n')
	_, err := l.w.Write(buf)
	return err
}

func (l *lines) Recv() (json.RawMessage, error) {
	for {
		line, err := ReadLine(l.r, MaxMessage)
		if len(line) > 0 {
			return line, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

func (l *lines) Close() error {
	if l.c == nil {
		return nil
	}
	return l.c.Close()
}

// ReadLine reads one line without its ending, skipping nothing. A line
// longer than limit is an error. The error is returned with the last line
// when the input ends without a newline.
func ReadLine(r *bufio.Reader, limit int) ([]byte, error) {
	var line []byte
	for {
		chunk, err := r.ReadSlice('\n')
		line = append(line, chunk...)
		if len(line) > limit {
			return nil, fmt.Errorf("acp: message longer than %d bytes", limit)
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		for len(line) > 0 && (line[len(line)-1] == '\n' || line[len(line)-1] == '\r') {
			line = line[:len(line)-1]
		}
		return line, err
	}
}
