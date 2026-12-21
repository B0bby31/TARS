package postgres_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/postgres"
	"github.com/b0bby31/tars/internal/store/postgres/pgtest"
	"github.com/b0bby31/tars/internal/store/storetest"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

func TestPostgresStore(t *testing.T) {
	pgtest.URL(t)
	storetest.Run(t, func(t *testing.T) store.Store { return pgtest.Open(t) })
}

// TestWakeUpsCrossReplicas: a commit on one replica wakes subscribers on
// another, and opening a store twice applies the migrations once.
func TestWakeUpsCrossReplicas(t *testing.T) {
	url, schema := pgtest.Schema(t)
	a, b := pgtest.OpenSchema(t, url, schema), pgtest.OpenSchema(t, url, schema)
	defer a.Close()
	defer b.Close()
	ctx := context.Background()
	events, stop := b.Subscribe(store.TopicSessionEvents("s"))
	defer stop()
	// The listener wakes everyone when it connects; let that pass.
	time.Sleep(300 * time.Millisecond)
	select {
	case <-events:
	default:
	}
	err := a.WithSession(ctx, "s", func(tx store.SessionTx) error {
		tx.PutSession(&store.Session{ID: "s", Profile: "default", Status: api.SessionStatusIdle, CreatedAt: time.Now(), NextSeq: 1})
		tx.AppendEvent("r", agui.EventTypeCustom, json.RawMessage(`{"type":"CUSTOM"}`))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-events:
	case <-time.After(5 * time.Second):
		t.Fatal("the other replica was not woken")
	}
	got, err := b.ReadEvents(ctx, "s", 0, 0)
	if err != nil || len(got) != 1 || string(got[0].Payload) != `{"type":"CUSTOM"}` {
		t.Fatalf("the other replica read %+v, %v", got, err)
	}
}

// TestSessionCreationRace: many writers creating the same session at once
// leave exactly one, and none of them fails.
func TestSessionCreationRace(t *testing.T) {
	st := pgtest.Open(t)
	defer st.Close()
	ctx := context.Background()
	const writers = 12
	created := make(chan bool, writers)
	for i := 0; i < writers; i++ {
		go func() {
			made := false
			err := st.WithSession(ctx, "racy", func(tx store.SessionTx) error {
				made = false
				if tx.Session() != nil {
					return nil
				}
				made = true
				tx.PutSession(&store.Session{ID: "racy", Profile: "default", Status: api.SessionStatusIdle, CreatedAt: time.Now(), NextSeq: 1})
				tx.PutRun(&store.Run{SessionID: "racy", ID: "r", Ordinal: 1, Status: api.RunStatusQueued, CreatedAt: time.Now()})
				return nil
			})
			if err != nil {
				t.Error(err)
			}
			created <- made
		}()
	}
	n := 0
	for i := 0; i < writers; i++ {
		if <-created {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("%d writers created the session, want 1", n)
	}
}

// TestReplicasStartTogether: stores opened at once on an empty schema all
// come up, the migrations applied once.
func TestReplicasStartTogether(t *testing.T) {
	url, schema := pgtest.Schema(t)
	const replicas = 6
	errs := make(chan error, replicas)
	for i := 0; i < replicas; i++ {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			st, err := postgres.Open(ctx, url, postgres.Options{Schema: schema})
			if err == nil {
				st.Close()
			}
			errs <- err
		}()
	}
	for i := 0; i < replicas; i++ {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
}
