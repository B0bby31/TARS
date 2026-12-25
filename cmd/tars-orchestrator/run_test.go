package main

import (
	"context"
	"io"
	"math"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/memory"
)

func TestNumber(t *testing.T) {
	env := map[string]string{"N": " 12 ", "ZERO": "0", "WORD": "abc", "NEG": "-1", "FRACTION": "1.5", "BIG": "4294967296", "HUGE": "99999999999999999999"}
	get := func(name string) string { return env[name] }
	for name, want := range map[string]int64{"N": 12, "ZERO": 0, "UNSET": 7, "BIG": 4294967296} {
		if n, err := number(get, name, 7, math.MaxInt64); err != nil || n != want {
			t.Errorf("%s: %d %v, want %d", name, n, err, want)
		}
	}
	// What does not parse is an error, never the default or no limit.
	for _, name := range []string{"WORD", "NEG", "FRACTION", "HUGE"} {
		if n, err := number(get, name, 7, math.MaxInt64); err == nil {
			t.Errorf("%s=%q was read as %d", name, env[name], n)
		}
	}
	if _, err := number(get, "BIG", 0, math.MaxInt32); err == nil {
		t.Error("a number above the most allowed was accepted")
	}
	// Days and seconds that would overflow a duration are refused.
	env["DAYS"] = "106752"
	if _, err := number(get, "DAYS", 30, maxDays); err == nil {
		t.Error("more days than a duration holds were accepted")
	}
}

// closing is a store that says when it was closed.
type closing struct {
	store.Store
	closed atomic.Bool
}

func (c *closing) Close() { c.closed.Store(true); c.Store.Close() }

// TestShutDownOrder: requests under way on either port finish against an
// open store, a stream is ended, and the store is closed last.
func TestShutDownOrder(t *testing.T) {
	st := &closing{Store: memory.New()}
	a := app.New(app.Config{Token: "t", Store: st})
	a.Start()
	entered := make(chan struct{}, 2)
	// A request that is slow, then needs the store.
	slow := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/slow":
				entered <- struct{}{}
				time.Sleep(300 * time.Millisecond)
				if _, _, err := st.FleetWatermark(context.Background()); err != nil || st.closed.Load() {
					http.Error(w, "the store was closed under a request", http.StatusInternalServerError)
					return
				}
				w.WriteHeader(http.StatusNoContent)
			case "/stream":
				entered <- struct{}{}
				w.WriteHeader(http.StatusOK)
				w.(http.Flusher).Flush()
				<-r.Context().Done()
				if st.closed.Load() {
					t.Error("the store was closed before a stream had ended")
				}
			default:
				next.ServeHTTP(w, r)
			}
		})
	}
	streams, endStreams := context.WithCancel(context.Background())
	listen := func(h http.Handler) (*http.Server, string) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := &http.Server{Handler: h, BaseContext: func(net.Listener) context.Context { return streams }}
		go func() { _ = srv.Serve(ln) }()
		return srv, "http://" + ln.Addr().String()
	}
	srv, api := listen(slow(a.Handler))
	internal, in := listen(slow(a.Internal))

	if res, err := http.Get(in + "/readyz"); err != nil || res.StatusCode != http.StatusNoContent {
		t.Fatalf("ready before the shutdown: %v %v", res, err)
	}
	codes := make(chan int, 3)
	get := func(url string) {
		res, err := http.Get(url)
		if err != nil {
			t.Errorf("%s: %v", url, err)
			codes <- 0
			return
		}
		_, _ = io.Copy(io.Discard, res.Body)
		res.Body.Close()
		codes <- res.StatusCode
	}
	go get(api + "/slow")
	go get(in + "/slow")
	go get(api + "/stream")
	for i := 0; i < 3; i++ {
		<-entered
	}

	done := make(chan struct{})
	go func() { shutDown(a, srv, internal, endStreams, 200*time.Millisecond); close(done) }()
	// While it waits for the cluster to look away it serves, and says no.
	time.Sleep(50 * time.Millisecond)
	if res, err := http.Get(in + "/readyz"); err != nil || res.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("ready during the shutdown: %v %v", res, err)
	}
	if res, err := http.Get(in + "/healthz"); err != nil || res.StatusCode != http.StatusNoContent {
		t.Errorf("alive during the shutdown: %v %v", res, err)
	}
	got := map[int]int{}
	for i := 0; i < 3; i++ {
		got[<-codes]++
	}
	if got[http.StatusNoContent] != 2 || got[http.StatusOK] != 1 {
		t.Errorf("answers by status: %v", got)
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the shutdown did not end")
	}
	if !st.closed.Load() {
		t.Error("the store was left open")
	}
	if _, err := http.Get(api + "/v1/capabilities"); err == nil {
		t.Error("the API still listens")
	}
}
