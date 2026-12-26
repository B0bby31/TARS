package app_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/memory"
)

// failing is a store that can be made unreachable.
type failing struct {
	store.Store
	down atomic.Bool
}

func (f *failing) FleetWatermark(ctx context.Context) (int64, int64, error) {
	if f.down.Load() {
		return 0, 0, errors.New("connection refused")
	}
	return f.Store.FleetWatermark(ctx)
}

// listing is a set of profiles that are listed only after a while.
type listing struct {
	engine.Profiles
	synced atomic.Bool
}

func (l *listing) Synced() bool { return l.synced.Load() }

// TestProbes: a replica is ready while its profiles are listed, its store
// answers and it is not shutting down; it is alive throughout.
func TestProbes(t *testing.T) {
	st := &failing{Store: memory.New()}
	profiles := &listing{Profiles: app.DevProfiles()}
	a := app.New(app.Config{Token: "t", Store: st, Profiles: profiles})
	internal := httptest.NewServer(a.Internal)
	t.Cleanup(func() { internal.Close(); a.Close() })
	probe := func(path string) int {
		t.Helper()
		res, err := http.Get(internal.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		return res.StatusCode
	}
	check := func(when string, ready int) {
		t.Helper()
		if got := probe("/readyz"); got != ready {
			t.Errorf("%s: /readyz = %d, want %d", when, got, ready)
		}
		if got := probe("/healthz"); got != http.StatusNoContent {
			t.Errorf("%s: /healthz = %d", when, got)
		}
	}
	check("before the profiles are listed", http.StatusServiceUnavailable)
	profiles.synced.Store(true)
	check("once they are", http.StatusNoContent)
	st.down.Store(true)
	check("with the store unreachable", http.StatusServiceUnavailable)
	st.down.Store(false)
	check("with the store back", http.StatusNoContent)
	a.Drain()
	check("shutting down", http.StatusServiceUnavailable)
}
