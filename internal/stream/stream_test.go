package stream

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
)

// served runs a stream into a recorder and returns its body once it ends,
// failing the test if it does not end by itself.
func served(t *testing.T, serve func(ctx context.Context, rec *httptest.ResponseRecorder)) string {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		serve(ctx, rec)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		cancel()
		<-done
		t.Fatalf("the stream did not end; it sent %q", rec.Body.String())
	}
	return rec.Body.String()
}

// logData returns the data of each log event of an SSE body.
func logData(t *testing.T, body string) []string {
	t.Helper()
	var out []string
	for _, line := range strings.Split(body, "\n") {
		if raw, ok := strings.CutPrefix(line, "data: "); ok {
			var s string
			if err := json.Unmarshal([]byte(raw), &s); err != nil {
				t.Fatalf("data %q: %v", raw, err)
			}
			out = append(out, s)
		}
	}
	return out
}

// broken reads what it is given and then fails.
type broken struct {
	io.Reader
	err error
}

func (b *broken) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	if err == io.EOF {
		err = b.err
	}
	return n, err
}

// TestServeLinesLongLinesAndFailures: a line of any length arrives whole,
// in pieces that do not cut a character, and a source that breaks off ends
// the stream instead of looking like a log that went quiet.
func TestServeLinesLongLinesAndFailures(t *testing.T) {
	long := strings.Repeat("héllo wörld ", 200_000) // 2.6 MiB, no newline
	src := &broken{Reader: strings.NewReader("first\n" + long + "\nlast\npartial"), err: errors.New("the kubelet hung up")}
	body := served(t, func(ctx context.Context, rec *httptest.ResponseRecorder) {
		ServeLines(ctx, rec, src, Options{Keepalive: time.Hour})
	})
	got := logData(t, body)
	if len(got) < 4 || got[0] != "first" || got[len(got)-2] != "last" || got[len(got)-1] != "partial" {
		t.Fatalf("%d events, first %q, last two %q", len(got), got[0], got[len(got)-2:])
	}
	pieces := got[1 : len(got)-2]
	if strings.Join(pieces, "") != long {
		t.Fatalf("the long line arrived as %d pieces of %d bytes in all, want %d bytes", len(pieces), len(strings.Join(pieces, "")), len(long))
	}
	for i, piece := range pieces {
		// A piece is a bufferful, and the start of a character the last
		// piece had no room to finish.
		if len(piece) > maxLine+utf8.UTFMax || strings.ContainsRune(piece, utf8.RuneError) {
			t.Fatalf("piece %d has %d bytes, or a character cut in two", i, len(piece))
		}
	}
}

// fleetStore is a fleet log that retention can shorten.
type fleetStore struct {
	store.Store
	mu     sync.Mutex
	events []store.FleetEvent
	pruned int64
	// onRead runs before each read, with how many came before.
	onRead func(n int)
	reads  int
}

func (f *fleetStore) Subscribe(string) (<-chan struct{}, func()) { return nil, func() {} }

func (f *fleetStore) ReadFleetEvents(_ context.Context, after int64, limit int) ([]store.FleetEvent, error) {
	f.mu.Lock()
	n := f.reads
	f.reads++
	f.mu.Unlock()
	if f.onRead != nil {
		f.onRead(n)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []store.FleetEvent
	for _, ev := range f.events {
		if ev.Seq > after && ev.Seq > f.pruned && len(out) < limit {
			out = append(out, ev)
		}
	}
	return out, nil
}

func (f *fleetStore) FleetWatermark(context.Context) (int64, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.events[len(f.events)-1].Seq, f.pruned, nil
}

// TestServeFleetEndsWhenItFallsBehindRetention: a fleet stream whose next
// events were pruned ends, rather than go on past the hole as if nothing
// were missing.
func TestServeFleetEndsWhenItFallsBehindRetention(t *testing.T) {
	st := &fleetStore{}
	for seq := int64(1); seq <= 10; seq++ {
		st.events = append(st.events, store.FleetEvent{Seq: seq, Type: "session.updated", Payload: json.RawMessage(`{}`)})
	}
	st.onRead = func(n int) {
		if n == 1 { // after the first batch went out
			st.mu.Lock()
			st.pruned = 7
			st.mu.Unlock()
		}
	}
	body := served(t, func(ctx context.Context, rec *httptest.ResponseRecorder) {
		ServeFleet(ctx, rec, st, 2, Options{Batch: 2, Keepalive: time.Hour, Poll: 10 * time.Millisecond})
	})
	if !strings.Contains(body, "id: 4\n") || strings.Contains(body, "id: 8\n") {
		t.Fatalf("the stream sent %q; want it to end after 4, before the hole", body)
	}

	// A hole that retention did not make is none of the stream's business.
	st = &fleetStore{events: []store.FleetEvent{{Seq: 1, Type: "a", Payload: json.RawMessage(`{}`)}, {Seq: 5, Type: "a", Payload: json.RawMessage(`{}`)}}}
	ctx, cancel := context.WithCancel(context.Background())
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		ServeFleet(ctx, rec, st, 1, Options{Keepalive: time.Hour, Poll: 10 * time.Millisecond})
	}()
	time.Sleep(100 * time.Millisecond)
	cancel()
	<-done
	if !strings.Contains(rec.Body.String(), "id: 5\n") {
		t.Fatalf("the stream sent %q", rec.Body.String())
	}
}

// TestServeFleetEndsWhenAllItHasNotReadIsPruned: retention took everything
// after the cursor and nothing is written since. The stream ends all the
// same, rather than wait for an event that would show the hole.
func TestServeFleetEndsWhenAllItHasNotReadIsPruned(t *testing.T) {
	st := &fleetStore{}
	for seq := int64(1); seq <= 7; seq++ {
		st.events = append(st.events, store.FleetEvent{Seq: seq, Type: "session.updated", Payload: json.RawMessage(`{}`)})
	}
	st.onRead = func(n int) {
		if n == 1 { // after 3 and 4 went out
			st.mu.Lock()
			st.pruned = 7
			st.mu.Unlock()
		}
	}
	body := served(t, func(ctx context.Context, rec *httptest.ResponseRecorder) {
		ServeFleet(ctx, rec, st, 2, Options{Batch: 2, Keepalive: time.Hour, Poll: 10 * time.Millisecond})
	})
	if !strings.Contains(body, "id: 4\n") || strings.Contains(body, "id: 5\n") {
		t.Fatalf("the stream sent %q; want it to end after 4", body)
	}
}

// runStore has a finished run whose events may be gone.
type runStore struct {
	store.Store
	events []store.Event
	run    store.Run
}

func (r *runStore) Subscribe(string) (<-chan struct{}, func()) { return nil, func() {} }

func (r *runStore) ReadEvents(_ context.Context, _ string, after int64, _ int) ([]store.Event, error) {
	var out []store.Event
	for _, ev := range r.events {
		if ev.Seq > after {
			out = append(out, ev)
		}
	}
	return out, nil
}

func (r *runStore) GetRun(context.Context, string, string) (*store.Run, error) {
	run := r.run
	return &run, nil
}

// TestRunStreamEndsWhenItsRunIsOver: a stream of one run ends when the run
// has, also when the terminal event that would have ended it is no longer
// kept.
func TestRunStreamEndsWhenItsRunIsOver(t *testing.T) {
	ended := time.Now()
	st := &runStore{run: store.Run{ID: "r", Status: "succeeded", StartSeq: 3, FinishedAt: &ended}}
	// Only a later run's events are left.
	st.events = []store.Event{{Seq: 9, RunID: "r2", Type: agui.EventTypeRunStarted, Payload: json.RawMessage(`{"type":"RUN_STARTED"}`)}}
	body := served(t, func(ctx context.Context, rec *httptest.ResponseRecorder) {
		ServeSession(ctx, rec, st, SessionRequest{SessionID: "s", AfterSeq: 2, RunID: "r"}, Options{Keepalive: time.Hour, Poll: time.Hour})
	})
	if strings.Contains(body, "data:") {
		t.Fatalf("the stream of a pruned run sent %q", body)
	}

	// A run that is still going is waited for.
	st = &runStore{run: store.Run{ID: "r", Status: "running", StartSeq: 3}}
	ctx, cancel := context.WithCancel(context.Background())
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		ServeSession(ctx, rec, st, SessionRequest{SessionID: "s", AfterSeq: 2, RunID: "r"}, Options{Keepalive: time.Hour, Poll: 10 * time.Millisecond})
	}()
	time.Sleep(100 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("the stream of a running run ended")
	default:
	}
	cancel()
	<-done
}
