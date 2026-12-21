package relay

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/resulttool"
)

// Runner is the sandbox's side of the relay. It dials the orchestrator,
// waits to be told to start, runs the harness and passes its ACP through in
// both directions. It outlives its connection: what the harness says is
// kept until the orchestrator has stored it, and sent again to whichever
// replica the relay reaches next.
type Runner struct {
	// URL is the attach endpoint, ws:// or wss://.
	URL string
	// Token returns the credential that says which pod this is. It is read
	// at every dial, since a projected token is rotated.
	Token func() (string, error)
	// Harness is the command that speaks ACP on its standard streams.
	Harness []string
	// Dir is the workspace, where the harness runs.
	Dir string
	// Env is the harness's environment; nil means this process's.
	Env []string
	// Prepare, when set, readies the workspace before the harness starts.
	Prepare func(ctx context.Context, start Start) error
	// ResultSocket, when set, is a unix socket path on which the result
	// tool hands in structured results.
	ResultSocket string
	// BufferBytes bounds the output kept until it is acknowledged. When it
	// is full the harness is not read: backpressure, never loss. Zero
	// means DefaultBufferBytes.
	BufferBytes int
	// Reconnect is how long the relay keeps trying to reach an orchestrator
	// before it gives up. Zero means DefaultReconnect.
	Reconnect time.Duration
	// Stderr receives the harness's diagnostics; nil means os.Stderr.
	Stderr io.Writer
	// Trace, when set, receives every ACP message, one a line, prefixed
	// with its direction. It is for debugging a harness and holds prompts.
	Trace  io.Writer
	Logger *slog.Logger
}

const (
	// DefaultBufferBytes is how much unacknowledged output a relay keeps.
	DefaultBufferBytes = 32 << 20
	// DefaultReconnect is how long a relay looks for an orchestrator.
	DefaultReconnect = 10 * time.Minute
)

// errFinal wraps a reason for which the relay stops for good.
type errFinal struct{ error }

func final(err error) error { return errFinal{err} }

// run is the state of one Runner.Run.
type run struct {
	r   *Runner
	log *slog.Logger
	ctx context.Context

	mu   sync.Mutex
	cond *sync.Cond // signalled when the buffer or the connection changes
	// buf holds the numbered frames not yet acknowledged, in order.
	buf   []Frame
	bytes int
	seq   int64 // the last number given out
	acked int64
	// conn counts connections, so that a sender knows when its own is over.
	conn int

	// started is set once the harness has been asked to start; it never
	// starts twice.
	started bool
	stdin   io.WriteCloser
	// early holds what arrived for the harness before it was running.
	early [][]byte
	hm    sync.Mutex // one write to the harness at a time
	// seen holds the JSON-RPC requests and answers already passed to the
	// harness. An orchestrator that takes a session over repeats what the
	// one before it may or may not have sent.
	seen map[string]struct{}
	// ended receives why the harness, or its start, is over.
	ended chan error

	tm sync.Mutex // one trace line at a time
}

// Run relays until the harness exits, the orchestrator ends the session,
// no orchestrator can be reached any more, or ctx is done. It always
// returns an error saying which.
func (r *Runner) Run(ctx context.Context) error {
	if len(r.Harness) == 0 {
		return errors.New("relay: no harness command")
	}
	s := &run{r: r, log: r.Logger, seen: map[string]struct{}{}, ended: make(chan error, 1)}
	if s.log == nil {
		s.log = slog.Default()
	}
	s.cond = sync.NewCond(&s.mu)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.ctx = ctx
	go func() {
		<-ctx.Done()
		s.mu.Lock()
		s.cond.Broadcast()
		s.mu.Unlock()
	}()

	window := r.Reconnect
	if window <= 0 {
		window = DefaultReconnect
	}
	giveUp := time.Now().Add(window)
	wait := 100 * time.Millisecond
	for {
		reached, err := s.connect()
		var fin errFinal
		switch {
		case errors.As(err, &fin):
			return fmt.Errorf("relay: %w", fin.error)
		case ctx.Err() != nil:
			return fmt.Errorf("relay: %w", ctx.Err())
		}
		if reached {
			giveUp, wait = time.Now().Add(window), 100*time.Millisecond
		}
		if time.Now().After(giveUp) {
			s.stopHarness()
			return fmt.Errorf("relay: no orchestrator for %s: %w", window, err)
		}
		s.log.Warn("orchestrator connection lost; trying again", "error", err, "in", wait.String())
		select {
		case <-ctx.Done():
		case <-time.After(wait + time.Duration(rand.Int64N(int64(wait)/2+1))):
		}
		wait = min(wait*2, 5*time.Second)
	}
}

func (s *run) trace(direction string, msg []byte) {
	if s.r.Trace != nil {
		s.tm.Lock()
		fmt.Fprintf(s.r.Trace, "%s %s\n", direction, msg)
		s.tm.Unlock()
	}
}

// enqueue numbers a frame and keeps it until it is acknowledged. It blocks
// while the buffer is full.
func (s *run) enqueue(f Frame) error {
	limit := s.r.BufferBytes
	if limit <= 0 {
		limit = DefaultBufferBytes
	}
	size := len(f.Payload) + len(f.Result)
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.bytes+size > limit && len(s.buf) > 0 && s.ctx.Err() == nil {
		s.cond.Wait()
	}
	if s.ctx.Err() != nil {
		return s.ctx.Err()
	}
	s.seq++
	f.Seq = s.seq
	s.buf = append(s.buf, f)
	s.bytes += size
	s.cond.Broadcast()
	return nil
}

// ack drops what the orchestrator has stored.
func (s *run) ack(seq int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if seq <= s.acked {
		return
	}
	s.acked = seq
	n := 0
	for n < len(s.buf) && s.buf[n].Seq <= seq {
		s.bytes -= len(s.buf[n].Payload) + len(s.buf[n].Result)
		n++
	}
	s.buf = append(s.buf[:0:0], s.buf[n:]...)
	s.cond.Broadcast()
}

// connect holds one connection to an orchestrator for as long as it lasts.
// reached says the orchestrator took the relay in. A final error ends the
// relay; any other means: try again.
func (s *run) connect() (bool, error) {
	var reached atomic.Bool
	token, err := s.r.Token()
	if err != nil {
		return false, fmt.Errorf("read attach credential: %w", err)
	}
	dialer := websocket.Dialer{HandshakeTimeout: 30 * time.Second, ReadBufferSize: 64 << 10, WriteBufferSize: 64 << 10}
	ws, res, err := dialer.DialContext(s.ctx, s.r.URL, http.Header{"Authorization": {"Bearer " + token}})
	if err != nil {
		if res != nil && (res.StatusCode == http.StatusUnauthorized || res.StatusCode == http.StatusForbidden) {
			return false, final(fmt.Errorf("attach refused with status %d", res.StatusCode))
		}
		return false, fmt.Errorf("attach: %w", err)
	}
	defer ws.Close()
	ws.SetReadLimit(MaxFrame)
	alive := func() { _ = ws.SetReadDeadline(time.Now().Add(DeadAfter)) }
	alive()
	var wm sync.Mutex
	write := func(f Frame) error {
		raw, err := json.Marshal(f)
		if err != nil {
			return err
		}
		wm.Lock()
		defer wm.Unlock()
		_ = ws.SetWriteDeadline(time.Now().Add(WriteWait))
		return ws.WriteMessage(websocket.TextMessage, raw)
	}
	ws.SetPingHandler(func(data string) error {
		alive()
		wm.Lock()
		defer wm.Unlock()
		return ws.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(WriteWait))
	})
	leave := func(cause error) error {
		wm.Lock()
		_ = ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, truncate(cause.Error(), 100)), time.Now().Add(time.Second))
		wm.Unlock()
		return final(cause)
	}

	s.mu.Lock()
	s.conn++
	mine := s.conn
	hello := Frame{V: Version, LastAckedSeq: &s.acked, Started: s.started}
	s.cond.Broadcast() // the sender of an earlier connection leaves
	s.mu.Unlock()
	if err := write(hello); err != nil {
		return false, err
	}

	// The orchestrator's frames. Reading never waits on the harness's
	// start, so pings are answered throughout.
	gone := make(chan error, 1)
	go func() {
		for {
			var f Frame
			_, raw, err := ws.ReadMessage()
			if err == nil {
				alive()
				err = json.Unmarshal(raw, &f)
			}
			if err != nil {
				gone <- err
				return
			}
			switch {
			case f.LastAckedSeq != nil:
				// Taken in: everything after this is wanted, again or for
				// the first time.
				if err := s.resume(*f.LastAckedSeq, mine, write); err != nil {
					gone <- final(err)
					return
				}
				reached.Store(true)
			case f.Ack != nil:
				s.ack(*f.Ack)
			case f.Start != nil:
				s.start(*f.Start)
			case f.Payload != nil:
				if err := s.toHarness(f.Payload); err != nil {
					gone <- final(err)
					return
				}
			}
		}
	}()

	select {
	case err := <-s.ended:
		// Give what the harness said last a moment to get out.
		s.drain(time.Second)
		return reached.Load(), leave(err)
	case <-s.ctx.Done():
		s.stopHarness()
		return reached.Load(), leave(s.ctx.Err())
	case err := <-gone:
		var fin errFinal
		if errors.As(err, &fin) {
			s.stopHarness()
			return reached.Load(), leave(fin.error)
		}
		// How the orchestrator closed says whether to come back.
		var ce *websocket.CloseError
		if errors.As(err, &ce) && (ce.Code == CloseEnded || ce.Code == CloseRefused) {
			s.stopHarness()
			return reached.Load(), final(fmt.Errorf("the orchestrator ended the session: %s", ce.Text))
		}
		return reached.Load(), err
	}
}

// resume starts sending on a connection: what the orchestrator has not
// stored, in order, then whatever the harness says next.
func (s *run) resume(from int64, mine int, write func(Frame) error) error {
	s.ack(from)
	s.mu.Lock()
	if len(s.buf) > 0 && s.buf[0].Seq != from+1 || len(s.buf) == 0 && s.seq != from {
		s.mu.Unlock()
		return fmt.Errorf("the orchestrator resumes after %d, but the relay holds %d and later", from, s.acked+1)
	}
	s.mu.Unlock()
	go func() {
		next := from + 1
		for {
			s.mu.Lock()
			for s.conn == mine && s.ctx.Err() == nil && s.seq < next {
				s.cond.Wait()
			}
			if s.conn != mine || s.ctx.Err() != nil {
				s.mu.Unlock()
				return
			}
			var f Frame
			found := false
			for i := range s.buf {
				if s.buf[i].Seq == next {
					f, found = s.buf[i], true
					break
				}
			}
			s.mu.Unlock()
			// An acknowledged frame is gone from the buffer: it needs no
			// sending.
			if found {
				if err := write(f); err != nil {
					return // the reader notices too
				}
			}
			next++
		}
	}()
	return nil
}

// drain waits until the buffer is empty, the connection is gone or the time
// is up.
func (s *run) drain(limit time.Duration) {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		empty := len(s.buf) == 0
		s.mu.Unlock()
		if empty {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// start prepares the workspace and starts the harness, once.
func (s *run) start(start Start) {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return
	}
	s.started = true
	s.mu.Unlock()
	go func() {
		if s.r.Prepare != nil {
			if err := s.r.Prepare(s.ctx, start); err != nil {
				s.ended <- fmt.Errorf("prepare the workspace: %w", err)
				return
			}
		}
		if err := s.runHarness(); err != nil {
			s.ended <- err
		}
	}()
}

// runHarness starts the harness and reads it until it ends.
func (s *run) runHarness() error {
	r := s.r
	cmd := exec.Command(r.Harness[0], r.Harness[1:]...)
	cmd.Dir, cmd.Env = r.Dir, r.Env
	cmd.Stderr = r.Stderr
	if cmd.Stderr == nil {
		cmd.Stderr = os.Stderr
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start the harness: %w", err)
	}
	// However often it is asked to, the harness is stopped and reaped once.
	var once sync.Once
	var exit error
	halt := func() error {
		once.Do(func() { exit = stop(cmd, stdin) })
		return exit
	}
	s.log.Info("harness started", "command", r.Harness[0], "pid", cmd.Process.Pid)
	if r.ResultSocket != "" {
		err := resulttool.Listen(s.ctx, r.ResultSocket, func(result json.RawMessage) error {
			s.trace("< result", result)
			return s.enqueue(Frame{Result: result})
		})
		if err != nil {
			_ = halt()
			return fmt.Errorf("listen for results: %w", err)
		}
	}
	// What was sent while the workspace was prepared goes first.
	s.hm.Lock()
	s.mu.Lock()
	s.stdin = stdin
	early := s.early
	s.early = nil
	s.mu.Unlock()
	for _, msg := range early {
		s.trace(">", msg)
		if _, err := stdin.Write(append(msg, '\n')); err != nil {
			s.hm.Unlock()
			_ = halt()
			return fmt.Errorf("write to the harness: %w", err)
		}
	}
	s.hm.Unlock()
	go func() {
		<-s.ctx.Done()
		_ = halt()
	}()

	reader := bufio.NewReaderSize(stdout, 64<<10)
	for {
		line, err := acp.ReadLine(reader, MaxFrame/2)
		if len(line) > 0 {
			if !json.Valid(line) {
				s.log.Warn("harness wrote something that is not JSON on stdout", "bytes", len(line))
			} else {
				s.trace("<", line)
				if qerr := s.enqueue(Frame{Payload: append([]byte(nil), line...)}); qerr != nil {
					return qerr
				}
			}
		}
		if err != nil {
			// The harness closed its output: it has exited or is about to.
			werr := halt()
			return fmt.Errorf("the harness ended: %v (%v)", describe(werr), err)
		}
	}
}

func (s *run) stopHarness() {
	s.mu.Lock()
	stdin := s.stdin
	s.mu.Unlock()
	if stdin != nil {
		_ = stdin.Close() // runHarness sees its output end and reaps it
	}
}

// toHarness passes a message on, unless it repeats a request or an answer
// the harness already has.
func (s *run) toHarness(payload json.RawMessage) error {
	var msg struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
	}
	_ = json.Unmarshal(payload, &msg)
	s.mu.Lock()
	stdin := s.stdin
	if len(msg.ID) > 0 && string(msg.ID) != "null" {
		key := "a:" + string(msg.ID)
		if msg.Method != "" {
			key = "q:" + string(msg.ID)
		}
		if _, dup := s.seen[key]; dup {
			s.mu.Unlock()
			return nil
		}
		s.seen[key] = struct{}{}
	}
	if stdin == nil {
		// The harness is not up yet; it gets this first when it is.
		s.early = append(s.early, append([]byte(nil), payload...))
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()
	s.hm.Lock()
	defer s.hm.Unlock()
	s.trace(">", payload)
	if _, err := stdin.Write(append(append([]byte(nil), payload...), '\n')); err != nil {
		return fmt.Errorf("write to the harness: %w", err)
	}
	return nil
}

// stop ends the harness: closing its input is how an ACP agent is asked to
// leave, and it is killed if it does not.
func stop(cmd *exec.Cmd, stdin io.Closer) error {
	_ = stdin.Close()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		return err
	case <-time.After(3 * time.Second):
		_ = cmd.Process.Kill()
		return <-done
	}
}

func describe(err error) string {
	if err == nil {
		return "exit status 0"
	}
	return err.Error()
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}
