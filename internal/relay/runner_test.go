package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// orchestrator is the other end of a relay, driven by a test.
type orchestrator struct {
	t     *testing.T
	srv   *httptest.Server
	conns chan *websocket.Conn
}

func newOrchestrator(t *testing.T) *orchestrator {
	o := &orchestrator{t: t, conns: make(chan *websocket.Conn, 8)}
	up := websocket.Upgrader{}
	o.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		ws, err := up.Upgrade(w, r, nil)
		if err == nil {
			o.conns <- ws
		}
	}))
	t.Cleanup(o.srv.Close)
	return o
}

func (o *orchestrator) url() string { return "ws" + strings.TrimPrefix(o.srv.URL, "http") }

// accept waits for the relay to connect and returns its hello.
func (o *orchestrator) accept() (*websocket.Conn, Frame) {
	o.t.Helper()
	select {
	case ws := <-o.conns:
		return ws, read(o.t, ws)
	case <-time.After(10 * time.Second):
		o.t.Fatal("the relay did not connect")
		return nil, Frame{}
	}
}

func read(t *testing.T, ws *websocket.Conn) Frame {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(10 * time.Second))
	var f Frame
	if err := ws.ReadJSON(&f); err != nil {
		t.Fatalf("read from the relay: %v", err)
	}
	return f
}

func send(t *testing.T, ws *websocket.Conn, f Frame) {
	t.Helper()
	if err := ws.WriteJSON(f); err != nil {
		t.Fatalf("write to the relay: %v", err)
	}
}

func seqPtr(n int64) *int64 { return &n }

// quiet reports whether nothing arrives for a while.
func quiet(ws *websocket.Conn, d time.Duration) bool {
	_ = ws.SetReadDeadline(time.Now().Add(d))
	var f Frame
	err := ws.ReadJSON(&f)
	return err != nil
}

// start runs a relay whose harness is a shell script.
func start(t *testing.T, o *orchestrator, script string, tune func(*Runner)) chan error {
	t.Helper()
	r := &Runner{
		URL: o.url(), Token: func() (string, error) { return "secret", nil },
		Harness: []string{"sh", "-c", script}, Dir: t.TempDir(), Reconnect: 5 * time.Second, Linger: time.Second,
	}
	if tune != nil {
		tune(r)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("the relay did not stop")
		}
	})
	return done
}

// echo is a harness that says back whatever it is told.
const echo = `while IFS= read -r line; do printf '%s\n' "$line"; done`

func msg(id, method string) json.RawMessage {
	if method == "" {
		return json.RawMessage(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":{}}`, id))
	}
	if id == "" {
		return json.RawMessage(fmt.Sprintf(`{"jsonrpc":"2.0","method":%q}`, method))
	}
	return json.RawMessage(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"method":%q}`, id, method))
}

// TestReplayAfterReconnect: what the orchestrator has not acknowledged is
// sent again to whoever the relay reaches next, the harness is started
// once, and a request or an answer repeated by the next orchestrator
// reaches the harness once.
func TestReplayAfterReconnect(t *testing.T) {
	o := newOrchestrator(t)
	var prepared sync.WaitGroup
	prepared.Add(1)
	starts := 0
	start(t, o, echo, func(r *Runner) {
		r.Prepare = func(context.Context, Start) error {
			starts++
			prepared.Done()
			return nil
		}
	})

	ws, hello := o.accept()
	if hello.V != Version || hello.Started || hello.LastAckedSeq == nil || *hello.LastAckedSeq != 0 {
		t.Fatalf("first hello: %+v", hello)
	}
	send(t, ws, Frame{LastAckedSeq: seqPtr(0)})
	send(t, ws, Frame{Start: &Start{}})
	// Sent while the workspace is being prepared; none of it is lost.
	send(t, ws, Frame{Payload: msg(`"init"`, "initialize")})
	send(t, ws, Frame{Payload: msg(`"p1"`, "session/prompt")})
	send(t, ws, Frame{Payload: msg("7", "")})
	for want := int64(1); want <= 3; want++ {
		if f := read(t, ws); f.Seq != want {
			t.Fatalf("frame %d has seq %d", want, f.Seq)
		}
	}
	prepared.Wait()
	// Two of three are stored when the connection dies.
	send(t, ws, Frame{Ack: seqPtr(2)})
	time.Sleep(100 * time.Millisecond)
	_ = ws.UnderlyingConn().Close()

	ws, hello = o.accept()
	if !hello.Started {
		t.Fatalf("the relay came back without saying its harness runs: %+v", hello)
	}
	send(t, ws, Frame{LastAckedSeq: seqPtr(2)})
	send(t, ws, Frame{Start: &Start{}}) // ignored: it has started
	if f := read(t, ws); f.Seq != 3 || !strings.Contains(string(f.Payload), `"id":7`) {
		t.Fatalf("the unacknowledged frame was not sent again: %+v", f)
	}
	// The next orchestrator repeats what the last one may have sent, and
	// says something new.
	send(t, ws, Frame{Payload: msg(`"p1"`, "session/prompt")})
	send(t, ws, Frame{Payload: msg("7", "")})
	send(t, ws, Frame{Payload: msg("", "session/cancel")})
	send(t, ws, Frame{Payload: msg(`"p2"`, "session/prompt")})
	if f := read(t, ws); f.Seq != 4 || !strings.Contains(string(f.Payload), "session/cancel") {
		t.Fatalf("after the repeats came %+v, want the notification", f)
	}
	if f := read(t, ws); f.Seq != 5 || !strings.Contains(string(f.Payload), `"p2"`) {
		t.Fatalf("then came %+v, want the new request", f)
	}
	if starts != 1 {
		t.Fatalf("the workspace was prepared %d times", starts)
	}
}

// TestBackpressure: with its buffer full the relay stops reading the
// harness, and goes on when the orchestrator acknowledges.
func TestBackpressure(t *testing.T) {
	o := newOrchestrator(t)
	line := `{"x":"` + strings.Repeat("y", 90) + `"}` // about 100 bytes
	start(t, o, `i=0; while [ $i -lt 200 ]; do printf '%s\n' '`+line+`'; i=$((i+1)); done; exec sleep 60`, func(r *Runner) {
		r.BufferBytes = 1000
	})
	ws, _ := o.accept()
	send(t, ws, Frame{LastAckedSeq: seqPtr(0)})
	send(t, ws, Frame{Start: &Start{}})
	var last int64
	for !quiet(ws, 500*time.Millisecond) {
		last++
	}
	if last < 5 || last > 12 {
		t.Fatalf("%d frames arrived unacknowledged with room for about 10", last)
	}
	// The connection's read deadline has passed; the next one resumes.
	_ = ws.UnderlyingConn().Close()
	ws, hello := o.accept()
	if !hello.Started {
		t.Fatal("the relay lost track of its harness")
	}
	send(t, ws, Frame{LastAckedSeq: seqPtr(last)})
	got := last
	for got < 200 {
		f := read(t, ws)
		if f.Seq != got+1 {
			t.Fatalf("frame %d followed %d", f.Seq, got)
		}
		got = f.Seq
		send(t, ws, Frame{Ack: seqPtr(got)})
	}
}

// TestRelayEndings: the relay stops when its harness does, when the
// orchestrator ends the session or refuses it, and when nobody answers.
func TestRelayEndings(t *testing.T) {
	t.Run("the harness exits", func(t *testing.T) {
		o := newOrchestrator(t)
		done := start(t, o, `printf '%s\n' '{"bye":1}'`, nil)
		ws, _ := o.accept()
		send(t, ws, Frame{LastAckedSeq: seqPtr(0)})
		send(t, ws, Frame{Start: &Start{}})
		if f := read(t, ws); f.Seq != 1 {
			t.Fatalf("last words: %+v", f)
		}
		_ = ws.SetReadDeadline(time.Now().Add(10 * time.Second))
		_, _, err := ws.ReadMessage()
		if !websocket.IsCloseError(err, websocket.CloseGoingAway) {
			t.Fatalf("the relay left with %v, want a going-away close", err)
		}
		if err := <-done; err == nil || !strings.Contains(err.Error(), "the harness ended") {
			t.Fatalf("Run returned %v", err)
		}
		done <- err
	})
	for name, code := range map[string]int{"the session ends": CloseEnded, "the relay is refused": CloseRefused} {
		t.Run(name, func(t *testing.T) {
			o := newOrchestrator(t)
			done := start(t, o, echo, nil)
			ws, _ := o.accept()
			send(t, ws, Frame{LastAckedSeq: seqPtr(0)})
			send(t, ws, Frame{Start: &Start{}})
			time.Sleep(100 * time.Millisecond)
			_ = ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, "over"), time.Now().Add(time.Second))
			select {
			case err := <-done:
				if err == nil || !strings.Contains(err.Error(), "ended the session") {
					t.Fatalf("Run returned %v", err)
				}
				done <- err
			case <-time.After(10 * time.Second):
				t.Fatal("the relay kept going")
			}
		})
	}
	t.Run("the orchestrator asks it back", func(t *testing.T) {
		o := newOrchestrator(t)
		start(t, o, echo, nil)
		ws, _ := o.accept()
		send(t, ws, Frame{LastAckedSeq: seqPtr(0)})
		_ = ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(CloseRetry, "restarting"), time.Now().Add(time.Second))
		if _, hello := o.accept(); hello.Started {
			t.Fatal("a relay that never started says it has")
		}
	})
	t.Run("nobody is there", func(t *testing.T) {
		o := newOrchestrator(t)
		done := start(t, o, echo, func(r *Runner) { r.Reconnect = 700 * time.Millisecond })
		ws, _ := o.accept()
		send(t, ws, Frame{LastAckedSeq: seqPtr(0)})
		o.srv.CloseClientConnections()
		_ = ws.UnderlyingConn().Close()
		o.srv.Close()
		select {
		case err := <-done:
			if err == nil || !strings.Contains(err.Error(), "no orchestrator") {
				t.Fatalf("Run returned %v", err)
			}
			done <- err
		case <-time.After(15 * time.Second):
			t.Fatal("the relay kept trying")
		}
	})
	t.Run("the credential is refused", func(t *testing.T) {
		o := newOrchestrator(t)
		done := start(t, o, echo, func(r *Runner) { r.Token = func() (string, error) { return "wrong", nil } })
		select {
		case err := <-done:
			if err == nil || !strings.Contains(err.Error(), "401") {
				t.Fatalf("Run returned %v", err)
			}
			done <- err
		case <-time.After(10 * time.Second):
			t.Fatal("the relay kept trying")
		}
	})
}

// TestLastWordsAfterReconnect: the harness says something and exits while
// no orchestrator is connected. The next one takes its time to say where to
// resume. The relay waits for that, sends what the harness said and leaves
// only once it is stored.
func TestLastWordsAfterReconnect(t *testing.T) {
	o := newOrchestrator(t)
	done := start(t, o, `IFS= read -r line; sleep 0.3; printf '%s\n' '{"last":"words"}'`, nil)
	ws, _ := o.accept()
	send(t, ws, Frame{LastAckedSeq: seqPtr(0)})
	send(t, ws, Frame{Start: &Start{}})
	send(t, ws, Frame{Payload: msg("", "go")})
	time.Sleep(100 * time.Millisecond)
	_ = ws.UnderlyingConn().Close()

	ws, hello := o.accept()
	if !hello.Started {
		t.Fatalf("the relay came back as %+v", hello)
	}
	// The harness is long gone; the orchestrator is still finding the session.
	time.Sleep(2 * time.Second)
	select {
	case err := <-done:
		t.Fatalf("the relay left before it was taken in: %v", err)
	default:
	}
	send(t, ws, Frame{LastAckedSeq: seqPtr(0)})
	if f := read(t, ws); f.Seq != 1 || !strings.Contains(string(f.Payload), "words") {
		t.Fatalf("the harness's last words came as %+v", f)
	}
	send(t, ws, Frame{Ack: seqPtr(1)})
	_ = ws.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, _, err := ws.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseGoingAway) {
		t.Fatalf("the relay left with %v, want a going-away close", err)
	}
	if err := <-done; err == nil || !strings.Contains(err.Error(), "the harness ended") {
		t.Fatalf("Run returned %v", err)
	}
	done <- nil
}

// TestLastWordsSurviveALostConnection: the connection on which the relay
// was sending the harness's last words dies before they are stored. It
// comes back with them.
func TestLastWordsSurviveALostConnection(t *testing.T) {
	o := newOrchestrator(t)
	start(t, o, `printf '%s\n' '{"last":"words"}'`, func(r *Runner) { r.Linger = 5 * time.Second })
	ws, _ := o.accept()
	send(t, ws, Frame{LastAckedSeq: seqPtr(0)})
	send(t, ws, Frame{Start: &Start{}})
	if f := read(t, ws); f.Seq != 1 {
		t.Fatalf("last words: %+v", f)
	}
	_ = ws.UnderlyingConn().Close() // received, never stored

	ws, hello := o.accept()
	if !hello.Started || *hello.LastAckedSeq != 0 {
		t.Fatalf("the relay came back as %+v", hello)
	}
	send(t, ws, Frame{LastAckedSeq: seqPtr(0)})
	if f := read(t, ws); f.Seq != 1 || !strings.Contains(string(f.Payload), "words") {
		t.Fatalf("the harness's last words came again as %+v", f)
	}
	send(t, ws, Frame{Ack: seqPtr(1)})
	_ = ws.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, _, err := ws.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseGoingAway) {
		t.Fatalf("the relay left with %v, want a going-away close", err)
	}
}

// TestHarnessThatDoesNotReadItsInput: the harness is busy writing and does
// not read what it is sent, more of it than a pipe holds. The relay must go
// on reading the orchestrator all the same: the acknowledgements that keep
// its buffer from filling up, and the harness from stopping, come the same
// way.
func TestHarnessThatDoesNotReadItsInput(t *testing.T) {
	o := newOrchestrator(t)
	line := `{"x":"` + strings.Repeat("y", 90) + `"}`
	// Never reads its input; writes without end.
	start(t, o, `while :; do printf '%s\n' '`+line+`'; done`, func(r *Runner) { r.BufferBytes = 256 << 10 })
	ws, _ := o.accept()
	send(t, ws, Frame{LastAckedSeq: seqPtr(0)})
	send(t, ws, Frame{Start: &Start{}})
	// More than a pipe to the harness holds, and less than the relay may
	// keep for it.
	note := json.RawMessage(`{"jsonrpc":"2.0","method":"session/cancel","params":{"pad":"` + strings.Repeat("z", 4000) + `"}}`)
	for i := 0; i < 40; i++ {
		send(t, ws, Frame{Payload: note})
	}
	// Several times what the buffer holds arrives, which it only can if the
	// acknowledgements are taken.
	for got := int64(0); got < 10000; {
		f := read(t, ws)
		if f.Seq != got+1 {
			t.Fatalf("frame %d followed %d", f.Seq, got)
		}
		got = f.Seq
		send(t, ws, Frame{Ack: seqPtr(got)})
	}
}

// TestHarnessChildrenEndWithIt: what the harness started does not outlive
// it, and does not keep the relay waiting for the end of its output.
func TestHarnessChildrenEndWithIt(t *testing.T) {
	o := newOrchestrator(t)
	// A child that holds the harness's output open, and its pid.
	done := start(t, o, `sleep 300 & printf '{"pid":%d}\n' $!; exec cat`, nil)
	ws, _ := o.accept()
	send(t, ws, Frame{LastAckedSeq: seqPtr(0)})
	send(t, ws, Frame{Start: &Start{}})
	var child struct {
		PID int `json:"pid"`
	}
	if err := json.Unmarshal(read(t, ws).Payload, &child); err != nil || child.PID == 0 {
		t.Fatalf("the harness did not name its child: %v", err)
	}
	send(t, ws, Frame{Ack: seqPtr(1)})
	time.Sleep(50 * time.Millisecond)
	_ = ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(CloseEnded, "over"), time.Now().Add(time.Second))
	select {
	case err := <-done:
		done <- err
	case <-time.After(10 * time.Second):
		t.Fatal("the relay kept going")
	}
	deadline := time.Now().Add(10 * time.Second)
	for !errors.Is(syscall.Kill(child.PID, 0), syscall.ESRCH) {
		if time.Now().After(deadline) {
			_ = syscall.Kill(child.PID, syscall.SIGKILL)
			t.Fatalf("the harness's child %d outlived it", child.PID)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestResultSocketIsThereFirst: a harness finds the result socket from its
// first instruction on.
func TestResultSocketIsThereFirst(t *testing.T) {
	o := newOrchestrator(t)
	socket := filepath.Join(t.TempDir(), "r.sock")
	start(t, o, `if [ -S '`+socket+`' ]; then printf '%s\n' '{"socket":true}'; else printf '%s\n' '{"socket":false}'; fi; exec cat`,
		func(r *Runner) { r.ResultSocket = socket })
	ws, _ := o.accept()
	send(t, ws, Frame{LastAckedSeq: seqPtr(0)})
	send(t, ws, Frame{Start: &Start{}})
	if f := read(t, ws); !strings.Contains(string(f.Payload), "true") {
		t.Fatalf("the harness started before its result socket was there: %s", f.Payload)
	}
}

// TestSeenIsBounded: the relay remembers the newest requests and answers it
// passed on, not all of them for ever.
func TestSeenIsBounded(t *testing.T) {
	s := &run{r: &Runner{}, seen: map[string]struct{}{}}
	s.cond = sync.NewCond(&s.mu)
	for i := 0; i < maxSeen+100; i++ {
		if err := s.toHarness(msg(fmt.Sprintf(`"p%d"`, i), "session/prompt")); err != nil {
			t.Fatal(err)
		}
		s.input, s.inputBytes = nil, 0 // taken by the harness
	}
	if len(s.seen) != maxSeen || len(s.seenRing) != maxSeen {
		t.Fatalf("the relay remembers %d ids, want %d", len(s.seen), maxSeen)
	}
	// The newest are still told apart from new ones.
	_ = s.toHarness(msg(fmt.Sprintf(`"p%d"`, maxSeen+99), "session/prompt"))
	if len(s.input) != 0 {
		t.Fatal("a request the relay had just passed on was passed on again")
	}
	_ = s.toHarness(msg(`"new"`, "session/prompt"))
	if len(s.input) != 1 {
		t.Fatal("a new request was not passed on")
	}
}
