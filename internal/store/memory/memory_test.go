package memory_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/memory"
	"github.com/b0bby31/tars/internal/store/storetest"
	"github.com/b0bby31/tars/pkg/api"
)

func TestMemoryStore(t *testing.T) {
	storetest.Run(t, func(*testing.T) store.Store { return memory.New() })
}

// TestIdempotencyFollowsTheClock: keys expire by the clock the store was
// given, not the wall clock.
func TestIdempotencyFollowsTheClock(t *testing.T) {
	now := time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC)
	st := memory.New(memory.WithClock(func() time.Time { return now }))
	storetest.IdempotencyClock(t, st, &now)
}

// TestFleetAgeFollowsTheClock: fleet events are aged by the same clock.
func TestFleetAgeFollowsTheClock(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC)
	st := memory.New(memory.WithClock(func() time.Time { return now }))
	err := st.WithSession(ctx, "s", func(tx store.SessionTx) error {
		tx.PutSession(&store.Session{ID: "s", Profile: "default", Status: api.SessionStatusIdle, CreatedAt: now, NextSeq: 1})
		tx.AppendFleet(api.FleetSessionUpdated, func(int64) json.RawMessage { return json.RawMessage(`{}`) })
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if out, err := st.Prune(ctx, store.Retention{Now: now.Add(30 * time.Minute), Fleet: time.Hour}); err != nil || out.FleetEvents != 0 {
		t.Fatalf("young fleet event: %+v %v", out, err)
	}
	if out, err := st.Prune(ctx, store.Retention{Now: now.Add(2 * time.Hour), Fleet: time.Hour}); err != nil || out.FleetEvents != 1 {
		t.Fatalf("old fleet event: %+v %v", out, err)
	}
}
