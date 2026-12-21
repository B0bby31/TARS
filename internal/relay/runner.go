package relay

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/resulttool"
)

// Runner is the sandbox's side of the relay. It dials the orchestrator,
// waits to be told to start, runs the harness and passes its ACP through in
// both directions.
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
	// Stderr receives the harness's diagnostics; nil means os.Stderr.
	Stderr io.Writer
	// Trace, when set, receives every ACP message, one a line, prefixed
	// with its direction. It is for debugging a harness and holds prompts.
	Trace  io.Writer
	Logger *slog.Logger
}

// Run relays until the harness exits, the orchestrator goes away or ctx is
// done. It always returns an error saying which.
func (r *Runner) Run(ctx context.Context) error {
	log := r.Logger
	if log == nil {
		log = slog.Default()
	}
	if len(r.Harness) == 0 {
		return errors.New("relay: no harness command")
	}
	token, err := r.Token()
	if err != nil {
		return fmt.Errorf("relay: read attach credential: %w", err)
	}
	dialer := websocket.Dialer{HandshakeTimeout: 30 * time.Second, ReadBufferSize: 64 << 10, WriteBufferSize: 64 << 10}
	ws, res, err := dialer.DialContext(ctx, r.URL, http.Header{"Authorization": {"Bearer " + token}})
	if err != nil {
		if res != nil {
			return fmt.Errorf("relay: attach refused with status %d: %w", res.StatusCode, err)
		}
		return fmt.Errorf("relay: attach: %w", err)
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
		return ws.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(WriteWait))
	})
	read := func() (Frame, error) {
		var f Frame
		_, raw, err := ws.ReadMessage()
		if err != nil {
			return f, err
		}
		alive()
		return f, json.Unmarshal(raw, &f)
	}
	var tm sync.Mutex
	trace := func(direction string, msg []byte) {
		if r.Trace != nil {
			tm.Lock()
			fmt.Fprintf(r.Trace, "%s %s\n", direction, msg)
			tm.Unlock()
		}
	}
	// Leaving for any reason unblocks the reader.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		<-ctx.Done()
		_ = ws.Close()
	}()

	zero := int64(0)
	if err := write(Frame{LastAckedSeq: &zero}); err != nil {
		return fmt.Errorf("relay: %w", err)
	}
	// Until told to start there is no harness; nothing else is expected.
	var start *Start
	for start == nil {
		f, err := read()
		if err != nil {
			return fmt.Errorf("relay: waiting to be started: %w", err)
		}
		start = f.Start
	}
	if r.Prepare != nil {
		if err := r.Prepare(ctx, *start); err != nil {
			return r.leave(ws, &wm, fmt.Errorf("prepare the workspace: %w", err))
		}
	}

	cmd := exec.Command(r.Harness[0], r.Harness[1:]...)
	cmd.Dir, cmd.Env = r.Dir, r.Env
	cmd.Stderr = r.Stderr
	if cmd.Stderr == nil {
		cmd.Stderr = os.Stderr
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return r.leave(ws, &wm, err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return r.leave(ws, &wm, err)
	}
	if err := cmd.Start(); err != nil {
		return r.leave(ws, &wm, fmt.Errorf("start the harness: %w", err))
	}
	log.Info("harness started", "command", r.Harness[0], "pid", cmd.Process.Pid)

	// What the relay sends is numbered in the order it is sent.
	var sm sync.Mutex
	var seq int64
	numbered := func(f Frame) error {
		sm.Lock()
		defer sm.Unlock()
		seq++
		f.Seq = seq
		return write(f)
	}
	if r.ResultSocket != "" {
		err := resulttool.Listen(ctx, r.ResultSocket, func(result json.RawMessage) error {
			trace("< result", result)
			return numbered(Frame{Result: result})
		})
		if err != nil {
			_ = stop(cmd, stdin)
			return r.leave(ws, &wm, fmt.Errorf("listen for results: %w", err))
		}
	}

	// Harness output to the orchestrator.
	out := make(chan error, 1)
	go func() {
		reader := bufio.NewReaderSize(stdout, 64<<10)
		for {
			line, err := acp.ReadLine(reader, MaxFrame/2)
			if len(line) > 0 {
				if !json.Valid(line) {
					log.Warn("harness wrote something that is not JSON on stdout", "bytes", len(line))
				} else {
					trace("<", line)
					if werr := numbered(Frame{Payload: line}); werr != nil {
						out <- werr
						return
					}
				}
			}
			if err != nil {
				out <- err
				return
			}
		}
	}()
	// Orchestrator messages to the harness.
	in := make(chan error, 1)
	go func() {
		for {
			f, err := read()
			if err != nil {
				in <- err
				return
			}
			if f.Payload == nil {
				continue // acknowledgements need nothing yet
			}
			trace(">", f.Payload)
			if _, err := stdin.Write(append(f.Payload, '\n')); err != nil {
				in <- fmt.Errorf("write to the harness: %w", err)
				return
			}
		}
	}()

	var cause error
	select {
	case err := <-out:
		// The harness closed its output: it has exited or is about to.
		werr := stop(cmd, stdin)
		cause = fmt.Errorf("the harness ended: %v (%v)", describe(werr), err)
	case err := <-in:
		_ = stop(cmd, stdin)
		if ctx.Err() != nil {
			cause = ctx.Err()
		} else {
			cause = fmt.Errorf("the orchestrator went away: %w", err)
		}
	}
	return r.leave(ws, &wm, cause)
}

// leave tells the orchestrator why the relay is going, and returns why.
func (r *Runner) leave(ws *websocket.Conn, wm *sync.Mutex, cause error) error {
	wm.Lock()
	_ = ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, truncate(cause.Error(), 100)), time.Now().Add(time.Second))
	wm.Unlock()
	return fmt.Errorf("relay: %w", cause)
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
