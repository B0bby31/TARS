package stream

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestServeLines(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		ServeLines(ctx, rec, strings.NewReader("brain: one\nbrain: \"two\"\n"), Options{Keepalive: 20 * time.Millisecond})
	}()
	// The log has ended; the stream stays open with keepalives until the
	// client leaves.
	time.Sleep(150 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("the stream ended with the log")
	default:
	}
	cancel()
	<-done
	body := rec.Body.String()
	want := "event: log\ndata: \"brain: one\"\n\nevent: log\ndata: \"brain: \\\"two\\\"\"\n\n"
	if !strings.HasPrefix(body, want) || !strings.Contains(body[len(want):], ": keepalive") {
		t.Fatalf("stream = %q", body)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q", ct)
	}
}
