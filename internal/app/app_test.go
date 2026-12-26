package app_test

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/controlmcp"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/postgres/pgtest"
	"github.com/b0bby31/tars/internal/stream"
	"github.com/b0bby31/tars/internal/viewtoken"
	"github.com/b0bby31/tars/test/conformance"
)

// fast makes the engine's clocks tick quickly enough for tests.
func fast() engine.Config {
	return engine.Config{
		CancelGrace: 300 * time.Millisecond, StopTimeout: time.Second,
		ReapInterval: 50 * time.Millisecond, PollInterval: 200 * time.Millisecond, FlushInterval: 5 * time.Millisecond,
	}
}

// TestConformance runs the contract suite against the in-memory backend.
func TestConformance(t *testing.T) { conform(t, nil) }

// TestConformancePostgres runs it with PostgreSQL behind the same engine.
func TestConformancePostgres(t *testing.T) { conform(t, pgtest.Open(t)) }

func conform(t *testing.T, st store.Store) {
	a := app.New(app.Config{
		Token: "test-token", Store: st, Engine: fast(), Stream: stream.Options{Keepalive: 100 * time.Millisecond},
		Blobs: objectStore(t), // so the artifact checks apply
		Views: &app.Views{Signer: viewSigner(t), StreamURL: "wss://stream.example.com"},
	})
	a.Start()
	srv := httptest.NewServer(a.Handler)
	a.SetControlURL(srv.URL + controlmcp.Path)
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
		a.Close()
	})
	t.Run("suite", func(t *testing.T) {
		conformance.Run(t, conformance.Config{BaseURL: srv.URL, Token: "test-token", Scripted: true, Patience: 10 * time.Second})
	})
}

func viewSigner(t *testing.T) *viewtoken.Signer {
	t.Helper()
	private, _, err := viewtoken.Generate()
	if err != nil {
		t.Fatal(err)
	}
	key, err := viewtoken.ParsePrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	return viewtoken.NewSigner(key)
}
