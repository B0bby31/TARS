// Package stream serves the event logs as Server-Sent Events: replay from a
// cursor, the hand-off to live, compaction, and keepalives.
package stream

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
)

// Options tunes streams. Zero values take the defaults.
type Options struct {
	// Keepalive is the interval between comments on a quiet stream.
	Keepalive time.Duration
	// Poll is the backstop for missed wake-ups.
	Poll time.Duration
	// WriteTimeout is how long one write may block before the client is
	// dropped. It reconnects with its cursor and loses nothing.
	WriteTimeout time.Duration
	// Batch is how many rows are read at a time.
	Batch int
}

func (o Options) withDefaults() Options {
	if o.Keepalive <= 0 {
		o.Keepalive = 15 * time.Second
	}
	if o.Poll <= 0 {
		o.Poll = 2 * time.Second
	}
	if o.WriteTimeout <= 0 {
		o.WriteTimeout = 30 * time.Second
	}
	if o.Batch <= 0 {
		o.Batch = 500
	}
	return o
}

// sse writes frames with LF line endings.
type sse struct {
	w       http.ResponseWriter
	rc      *http.ResponseController
	timeout time.Duration
}

func open(w http.ResponseWriter, timeout time.Duration) *sse {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream; charset=utf-8")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	s := &sse{w: w, rc: http.NewResponseController(w), timeout: timeout}
	_ = s.rc.Flush()
	return s
}

func (s *sse) write(p string) error {
	_ = s.rc.SetWriteDeadline(time.Now().Add(s.timeout))
	_, err := s.w.Write([]byte(p))
	return err
}

func (s *sse) frame(id int64, event string, data []byte) error {
	return s.write(fmt.Sprintf("id: %d\nevent: %s\ndata: %s\n\n", id, event, data))
}

func (s *sse) keepalive() error {
	if err := s.write(": keepalive\n\n"); err != nil {
		return err
	}
	return s.rc.Flush()
}

// SessionRequest selects what a session stream carries.
type SessionRequest struct {
	SessionID string
	// AfterSeq is the cursor: only later events are sent.
	AfterSeq int64
	// Compact merges adjacent deltas while replaying.
	Compact bool
	// RunID, when set, makes this the response to the POST that started the
	// run: only that run's events, RUN_STARTED without its input, and the
	// stream ends after the terminal event.
	RunID string
}

// ServeSession streams a session's AG-UI events until the client goes away,
// or for a run stream until the run's terminal event.
func ServeSession(ctx context.Context, w http.ResponseWriter, st store.Store, req SessionRequest, opts Options) {
	opts = opts.withDefaults()
	// Subscribing before reading closes the gap between replay and live.
	wake, unsubscribe := st.Subscribe(store.TopicSessionEvents(req.SessionID))
	defer unsubscribe()
	out := open(w, opts.WriteTimeout)
	keepalive := time.NewTicker(opts.Keepalive)
	defer keepalive.Stop()
	poll := time.NewTicker(opts.Poll)
	defer poll.Stop()

	cursor := req.AfterSeq
	var merge *merger
	if req.Compact {
		merge = &merger{}
	}
	send := func(ev store.Event) error { return out.frame(ev.Seq, "message", ev.Payload) }
	for {
		events, err := st.ReadEvents(ctx, req.SessionID, cursor, opts.Batch)
		if err != nil {
			return
		}
		for _, ev := range events {
			cursor = ev.Seq
			if req.RunID != "" {
				if ev.RunID != req.RunID {
					continue
				}
				if ev.Type == agui.EventTypeRunStarted {
					ev.Payload = without(ev.Payload, "input")
				}
			}
			for _, ready := range merge.push(ev) {
				if err := send(ready); err != nil {
					return
				}
			}
			if req.RunID != "" && (ev.Type == agui.EventTypeRunFinished || ev.Type == agui.EventTypeRunError) {
				_ = out.rc.Flush()
				return
			}
		}
		if len(events) == opts.Batch {
			continue
		}
		// Caught up. What follows is live and is sent as it is stored.
		for _, ready := range merge.flush() {
			if err := send(ready); err != nil {
				return
			}
		}
		merge = nil
		if err := out.rc.Flush(); err != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-poll.C:
		case <-keepalive.C:
			if err := out.keepalive(); err != nil {
				return
			}
		}
	}
}

// ServeFleet streams fleet events after a cursor until the client goes away.
func ServeFleet(ctx context.Context, w http.ResponseWriter, st store.Store, afterSeq int64, opts Options) {
	opts = opts.withDefaults()
	wake, unsubscribe := st.Subscribe(store.TopicFleet)
	defer unsubscribe()
	out := open(w, opts.WriteTimeout)
	keepalive := time.NewTicker(opts.Keepalive)
	defer keepalive.Stop()
	poll := time.NewTicker(opts.Poll)
	defer poll.Stop()

	cursor := afterSeq
	for {
		events, err := st.ReadFleetEvents(ctx, cursor, opts.Batch)
		if err != nil {
			return
		}
		for _, ev := range events {
			cursor = ev.Seq
			if err := out.frame(ev.Seq, ev.Type, ev.Payload); err != nil {
				return
			}
		}
		if len(events) == opts.Batch {
			continue
		}
		if err := out.rc.Flush(); err != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-poll.C:
		case <-keepalive.C:
			if err := out.keepalive(); err != nil {
				return
			}
		}
	}
}

// without returns a JSON object with one member removed.
func without(payload json.RawMessage, member string) json.RawMessage {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(payload, &obj); err != nil {
		return payload
	}
	if _, ok := obj[member]; !ok {
		return payload
	}
	delete(obj, member)
	out, err := json.Marshal(obj)
	if err != nil {
		return payload
	}
	return out
}

// ServeIdle holds an event stream open with keepalives and nothing else.
func ServeIdle(ctx context.Context, w http.ResponseWriter, opts Options) {
	opts = opts.withDefaults()
	out := open(w, opts.WriteTimeout)
	keepalive := time.NewTicker(opts.Keepalive)
	defer keepalive.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-keepalive.C:
			if out.keepalive() != nil {
				return
			}
		}
	}
}

// ServeLines sends each line of src as an SSE "log" event until src ends
// or ctx is done, with keepalives while it is quiet, then holds the stream
// open: a log that has ended is not an error to a client that follows it.
func ServeLines(ctx context.Context, w http.ResponseWriter, src io.Reader, opts Options) {
	opts = opts.withDefaults()
	out := open(w, opts.WriteTimeout)
	lines := make(chan string)
	go func() {
		defer close(lines)
		scan := bufio.NewScanner(src)
		scan.Buffer(make([]byte, 64<<10), 1<<20)
		for scan.Scan() {
			select {
			case lines <- scan.Text():
			case <-ctx.Done():
				return
			}
		}
	}()
	keepalive := time.NewTicker(opts.Keepalive)
	defer keepalive.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case line, ok := <-lines:
			if !ok {
				lines = nil // ended: only keepalives from here
				continue
			}
			data, _ := json.Marshal(line)
			if out.write(fmt.Sprintf("event: log\ndata: %s\n\n", data)) != nil || out.rc.Flush() != nil {
				return
			}
		case <-keepalive.C:
			if out.keepalive() != nil {
				return
			}
		}
	}
}
