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
	"syscall"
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
	// Optional when Resolve is set.
	Harness []string
	// Resolve, when set, selects and stages the harness at claim time and
	// returns its launch command and sanitized environment.
	Resolve func(ctx context.Context, start Start) (cmd []string, env []string, err error)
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
	// Linger is how long, once its harness has ended, the relay waits for
	// an orchestrator that has taken it in to store what the harness said
	// last. Zero means DefaultLinger.
	Linger time.Duration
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
	// DefaultLinger is how long a relay whose harness has ended waits for
	// its last output to be stored.
	DefaultLinger = 5 * time.Second
	// haltGrace is how long a harness whose input was closed has to leave
	// before it is killed.
	haltGrace = 3 * time.Second
	// maxSeen is how many requests and answers a relay remembers having
	// passed on. An orchestrator repeats only what belongs to the turn in
	// flight, so the oldest are safe to forget.
	maxSeen = 4096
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
	// input holds what the harness is still to be given, in order. The
	// connection's reader only ever adds to it: a harness that is slow to
	// take its input, or not up yet, must not keep the relay from reading
	// what the orchestrator sends, acknowledgements among it.
	input      [][]byte
	inputBytes int
	// seen holds the JSON-RPC requests and answers already passed to the
	// harness, and seenRing the newest maxSeen of them in the order they
	// came. An orchestrator that takes a session over repeats what the one
	// before it may or may not have sent.
	seen     map[string]struct{}
	seenRing []string
	seenAt   int
	// exited is closed when the harness, or its start, is over, and exit
	// says why.
	exited   chan struct{}
	exitOnce sync.Once
	exit     error
	// gone is closed when nothing of the harness is left: it was reaped and
	// its process group killed, or it never came to run.
	gone     chan struct{}
	goneOnce sync.Once

	tm sync.Mutex // one trace line at a time
}

// Run relays until the harness exits, the orchestrator ends the session,
// no orchestrator can be reached any more, or ctx is done. It always
// returns an error saying which.
func (r *Runner) Run(ctx context.Context) error {
	if len(r.Harness) == 0 && r.Resolve == nil {
		return errors.New("relay: no harness command or resolver")
	}
	s := &run{r: r, log: r.Logger, seen: map[string]struct{}{}, exited: make(chan struct{}), gone: make(chan struct{})}
	if s.log == nil {
		s.log = slog.Default()
	}
	s.cond = sync.NewCond(&s.mu)
	ctx, cancel := context.WithCancel(ctx)
	// Whoever called may exit as soon as this returns, and with it whatever
	// was still stopping the harness: that is waited for here.
	defer func() {
		cancel()
		s.reap()
	}()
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

	// The orchestrator's frames. Reading never waits on the harness, be it
	// for its start or for it to take its input, so pings are answered and
	// acknowledgements taken throughout.
	gone := make(chan error, 1)
	taken := make(chan struct{})
	go func() {
		resumed := false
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
				if resumed {
					continue // one sender a connection
				}
				// Taken in: everything after this is wanted, again or for
				// the first time.
				if err := s.resume(*f.LastAckedSeq, mine, write); err != nil {
					gone <- final(err)
					return
				}
				resumed = true
				reached.Store(true)
				close(taken)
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
	// lost is what a connection that ended means for the relay.
	lost := func(err error) error {
		var fin errFinal
		if errors.As(err, &fin) {
			s.stopHarness()
			return leave(fin.error)
		}
		// How the orchestrator closed says whether to come back.
		var ce *websocket.CloseError
		if errors.As(err, &ce) && (ce.Code == CloseEnded || ce.Code == CloseRefused) {
			s.stopHarness()
			return final(fmt.Errorf("the orchestrator ended the session: %s", ce.Text))
		}
		return err
	}

	select {
	case <-s.exited:
	case <-s.ctx.Done():
		s.stopHarness()
		return reached.Load(), leave(s.ctx.Err())
	case err := <-gone:
		return reached.Load(), lost(err)
	}
	// The harness is over. What it said last is still owed: the relay stays
	// until an orchestrator has taken it in and stored that, or has had its
	// time to. A connection lost before then is tried again.
	select {
	case <-taken:
	case <-s.ctx.Done():
		return reached.Load(), leave(s.ctx.Err())
	case err := <-gone:
		return reached.Load(), lost(err)
	}
	linger := s.r.Linger
	if linger <= 0 {
		linger = DefaultLinger
	}
	timeout := time.After(linger)
	for {
		s.mu.Lock()
		stored := len(s.buf) == 0
		s.mu.Unlock()
		if stored {
			return true, leave(s.exit)
		}
		select {
		case <-timeout:
			return true, leave(s.exit)
		case <-s.ctx.Done():
			return true, leave(s.ctx.Err())
		case err := <-gone:
			return true, lost(err)
		case <-time.After(20 * time.Millisecond):
		}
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
			// The buffer holds consecutive numbers, so a frame's place in
			// it follows from its number. What is below the first has been
			// acknowledged and needs no sending.
			first := s.seq + 1
			if len(s.buf) > 0 {
				first = s.buf[0].Seq
			}
			if next < first {
				next = first
				s.mu.Unlock()
				continue
			}
			f := s.buf[next-first]
			s.mu.Unlock()
			if err := write(f); err != nil {
				return // the reader notices too
			}
			next++
		}
	}()
	return nil
}

// end records why the harness, or its start, is over.
func (s *run) end(err error) {
	s.exitOnce.Do(func() {
		s.mu.Lock()
		s.exit = err
		close(s.exited)
		s.cond.Broadcast()
		s.mu.Unlock()
	})
}

// reap waits until a harness that was started is gone with all it started.
// The relay's context is done by now, which stops it; the wait is bounded by
// what stopping takes, with some room.
func (s *run) reap() {
	s.mu.Lock()
	started := s.started
	s.mu.Unlock()
	if !started {
		return
	}
	select {
	case <-s.gone:
	case <-time.After(haltGrace + 5*time.Second):
		s.log.Warn("the harness was not seen to end")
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
		// Whatever was started has been reaped by now; this is for a harness
		// that was not.
		defer s.goneOnce.Do(func() { close(s.gone) })
		if s.r.Prepare != nil {
			if err := s.r.Prepare(s.ctx, start); err != nil {
				s.end(fmt.Errorf("prepare the workspace: %w", err))
				return
			}
		}
		cmd, env := s.r.Harness, s.r.Env
		if s.r.Resolve != nil {
			var err error
			cmd, env, err = s.r.Resolve(s.ctx, start)
			if err != nil {
				s.end(fmt.Errorf("resolve harness: %w", err))
				return
			}
			if len(cmd) == 0 {
				s.end(errors.New("resolve harness: empty command"))
				return
			}
		}
		s.end(s.runHarness(cmd, env))
	}()
}

// runHarness starts the harness and reads it until it ends.
func (s *run) runHarness(harnessCmd, harnessEnv []string) error {
	r := s.r
	// The socket is there before anything that could look for it.
	if r.ResultSocket != "" {
		err := resulttool.Listen(s.ctx, r.ResultSocket, func(result json.RawMessage) error {
			s.trace("< result", result)
			return s.enqueue(Frame{Result: result})
		})
		if err != nil {
			return fmt.Errorf("listen for results: %w", err)
		}
	}
	cmd := exec.Command(harnessCmd[0], harnessCmd[1:]...)
	cmd.Dir, cmd.Env = r.Dir, harnessEnv
	cmd.Stderr = r.Stderr
	if cmd.Stderr == nil {
		cmd.Stderr = os.Stderr
	}
	// A process group of its own, so that what the harness starts can be
	// stopped with it; and no waiting on what such a process holds open.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = time.Second
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	// The harness writes to a pipe of the relay's own. Wait closes the pipes
	// it made itself, and would cut off whoever still reads one.
	stdout, theirs, err := os.Pipe()
	if err != nil {
		return err
	}
	defer stdout.Close()
	cmd.Stdout = theirs
	err = cmd.Start()
	_ = theirs.Close()
	if err != nil {
		return fmt.Errorf("start the harness: %w", err)
	}
	s.log.Info("harness started", "command", harnessCmd[0], "pid", cmd.Process.Pid)
	group := -cmd.Process.Pid
	reaped := make(chan struct{})
	var exit error
	go func() {
		exit = cmd.Wait()
		// Whatever it started goes with it, and with that the last hold on
		// its output, whose end the reader below waits for.
		_ = syscall.Kill(group, syscall.SIGKILL)
		close(reaped)
		s.goneOnce.Do(func() { close(s.gone) })
	}()
	// halt ends the harness: closing its input is how an ACP agent is asked
	// to leave, and it is killed, with all it started, if it does not.
	halt := func() error {
		_ = stdin.Close()
		select {
		case <-reaped:
		case <-time.After(haltGrace):
			_ = syscall.Kill(group, syscall.SIGKILL)
			<-reaped
		}
		return exit
	}
	s.mu.Lock()
	s.stdin = stdin
	s.mu.Unlock()
	go s.feed(stdin)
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
					_ = halt() // the relay is stopping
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

// feed writes the harness its input, in order, as fast as it takes it.
func (s *run) feed(stdin io.Writer) {
	for {
		s.mu.Lock()
		for len(s.input) == 0 && s.ctx.Err() == nil && s.exit == nil {
			s.cond.Wait()
		}
		if s.ctx.Err() != nil || s.exit != nil {
			s.mu.Unlock()
			return
		}
		msg := s.input[0]
		s.input = s.input[1:]
		s.inputBytes -= len(msg)
		s.mu.Unlock()
		s.trace(">", msg)
		if _, err := stdin.Write(append(msg, '\n')); err != nil {
			// A harness that takes no input any more is of no use.
			s.end(fmt.Errorf("write to the harness: %w", err))
			s.stopHarness()
			return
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

// toHarness queues a message for the harness, unless it repeats a request or
// an answer the harness already has. It never waits for the harness.
func (s *run) toHarness(payload json.RawMessage) error {
	var msg struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
	}
	_ = json.Unmarshal(payload, &msg)
	limit := s.r.BufferBytes
	if limit <= 0 {
		limit = DefaultBufferBytes
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.input) > 0 && s.inputBytes+len(payload) > limit {
		return fmt.Errorf("the harness has not taken %d bytes of input", s.inputBytes)
	}
	if len(msg.ID) > 0 && string(msg.ID) != "null" {
		key := "a:" + string(msg.ID)
		if msg.Method != "" {
			key = "q:" + string(msg.ID)
		}
		if _, dup := s.seen[key]; dup {
			return nil
		}
		s.remember(key)
	}
	s.input = append(s.input, append([]byte(nil), payload...))
	s.inputBytes += len(payload)
	s.cond.Broadcast()
	return nil
}

// remember notes that key was passed on, forgetting the oldest such note
// when there are maxSeen of them. The caller holds s.mu.
func (s *run) remember(key string) {
	if len(s.seenRing) < maxSeen {
		s.seenRing = append(s.seenRing, key)
	} else {
		delete(s.seen, s.seenRing[s.seenAt])
		s.seenRing[s.seenAt] = key
		s.seenAt = (s.seenAt + 1) % maxSeen
	}
	s.seen[key] = struct{}{}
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
