package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/postgres"
	"github.com/b0bby31/tars/internal/store/postgres/pgtest"
	"github.com/b0bby31/tars/internal/store/storetest"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

func newSession(id string) *store.Session {
	return &store.Session{ID: id, Profile: "default", Status: api.SessionStatusQueued, CreatedAt: time.Now(), NextSeq: 1}
}

func fleetEvent(tx store.SessionTx) {
	tx.AppendFleet(api.FleetSessionUpdated, func(seq int64) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"seq":%d}`, seq))
	})
}

// sql runs a statement in a test's schema.
func sql(t *testing.T, url, schema, statement string, args ...any) pgx.Rows {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(ctx) })
	if _, err := conn.Exec(ctx, "SET search_path TO "+pgx.Identifier{schema}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	rows, err := conn.Query(ctx, statement, args...)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// TestAdmissionWithOneConnection: admission does what it does under the
// lock through the pool, so the lock must not cost the pool a connection. A
// pool of one used to wait on itself for ever.
func TestAdmissionWithOneConnection(t *testing.T) {
	url, schema := pgtest.Schema(t)
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	st := pgtest.OpenSchema(t, url+sep+"pool_max_conns=1", schema)
	defer st.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const callers = 8
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := fmt.Sprintf("s%d", i)
			errs <- st.WithAdmission(ctx, func() error {
				if _, err := st.CountSessions(ctx, api.SessionStatusQueued); err != nil {
					return err
				}
				if _, err := st.QueuedSessions(ctx, 1); err != nil {
					return err
				}
				return st.WithSession(ctx, id, func(tx store.SessionTx) error {
					tx.PutSession(newSession(id))
					return nil
				})
			})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("admission on a pool of one connection: %v", err)
		}
	}
	if n, err := st.CountSessions(ctx, api.SessionStatusQueued); err != nil || n != callers {
		t.Fatalf("%d sessions, %v", n, err)
	}
}

// TestAdmissionExcludesReplicas: two stores on one schema admit one at a
// time, and stores on different schemas do not wait for each other.
func TestAdmissionExcludesReplicas(t *testing.T) {
	url, schema := pgtest.Schema(t)
	a, b := pgtest.OpenSchema(t, url, schema), pgtest.OpenSchema(t, url, schema)
	defer a.Close()
	defer b.Close()
	other := pgtest.Open(t)
	defer other.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	inside, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- a.WithAdmission(ctx, func() error {
			close(inside)
			<-release
			return nil
		})
	}()
	<-inside
	entered := make(chan struct{})
	second := make(chan error, 1)
	go func() {
		second <- b.WithAdmission(ctx, func() error {
			close(entered)
			return nil
		})
	}()
	// Another schema's admission is not held up.
	short, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	if err := other.WithAdmission(short, func() error { return nil }); err != nil {
		t.Fatalf("admission in another schema while this one's lock is held: %v", err)
	}
	select {
	case <-entered:
		t.Fatal("two replicas admitted at once")
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatal(err)
	}
}

// TestFleetPruneKeepsThePrefix: retention never removes a fleet event from
// behind one it keeps, whatever their ages, so pruned_through_seq never
// covers an event that is still there.
func TestFleetPruneKeepsThePrefix(t *testing.T) {
	url, schema := pgtest.Schema(t)
	st := pgtest.OpenSchema(t, url, schema)
	defer st.Close()
	ctx := context.Background()
	err := st.WithSession(ctx, "s", func(tx store.SessionTx) error {
		tx.PutSession(newSession("s"))
		for i := 0; i < 4; i++ {
			fleetEvent(tx)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Event 1 is old, 2 is young, 3 and 4 are old: as when a transaction
	// that began early committed late.
	sql(t, url, schema, `UPDATE fleet_events SET created_at = now() - interval '2 days' WHERE seq <> 2`).Close()

	out, err := st.Prune(ctx, store.Retention{Now: time.Now(), Fleet: 24 * time.Hour})
	if err != nil || out.FleetEvents != 1 {
		t.Fatalf("prune: %+v %v", out, err)
	}
	head, pruned, err := st.FleetWatermark(ctx)
	if err != nil || head != 4 || pruned != 1 {
		t.Fatalf("watermark: head %d pruned %d %v", head, pruned, err)
	}
	got, err := st.ReadFleetEvents(ctx, pruned, 0)
	if err != nil || len(got) != 3 || got[0].Seq != 2 || got[2].Seq != 4 {
		t.Fatalf("events after the pruned ones: %+v %v", got, err)
	}
}

// TestFleetEventAgeFollowsSequence: a fleet event's age is taken when it is
// written, not when its transaction began, so a slow transaction's events
// are not older than those that got lower sequence numbers meanwhile.
func TestFleetEventAgeFollowsSequence(t *testing.T) {
	url, schema := pgtest.Schema(t)
	st := pgtest.OpenSchema(t, url, schema)
	defer st.Close()
	ctx := context.Background()
	err := st.WithSession(ctx, "slow", func(slow store.SessionTx) error {
		slow.PutSession(newSession("slow"))
		fleetEvent(slow)
		time.Sleep(50 * time.Millisecond)
		// Begins later, commits first.
		return st.WithSession(ctx, "fast", func(fast store.SessionTx) error {
			fast.PutSession(newSession("fast"))
			fleetEvent(fast)
			return nil
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	rows := sql(t, url, schema, `SELECT session_id, created_at FROM fleet_events ORDER BY seq`)
	defer rows.Close()
	var ids []string
	var ages []time.Time
	for rows.Next() {
		var id string
		var at time.Time
		if err := rows.Scan(&id, &at); err != nil {
			t.Fatal(err)
		}
		ids, ages = append(ids, id), append(ages, at)
	}
	if len(ids) != 2 || ids[0] != "fast" || ids[1] != "slow" {
		t.Fatalf("fleet events in order: %v", ids)
	}
	if ages[1].Before(ages[0]) {
		t.Fatalf("seq 2 is dated %v, before seq 1 at %v", ages[1], ages[0])
	}
}

// TestPruneInBatches: a prune larger than a batch removes all it should,
// across several transactions.
func TestPruneInBatches(t *testing.T) {
	url, schema := pgtest.Schema(t)
	st := pgtest.OpenSchema(t, url, schema)
	defer st.Close()
	defer postgres.SetPruneBatches(2, 3)()
	ctx := context.Background()
	now := time.Now().UTC()
	longAgo := now.Add(-48 * time.Hour)
	const sessions = 7
	for i := 0; i < sessions; i++ {
		id := fmt.Sprintf("s%d", i)
		err := st.WithSession(ctx, id, func(tx store.SessionTx) error {
			s := newSession(id)
			s.Status, s.ClosedAt = api.SessionStatusClosed, &longAgo
			tx.PutSession(s)
			for j := 0; j < 3; j++ {
				tx.AppendEvent("r", agui.EventTypeCustom, json.RawMessage(`{}`))
			}
			fleetEvent(tx)
			tx.PutIdempotency(store.IdempotencyRecord{Path: "p", Key: id, RequestHash: "h", SessionID: id, RunID: "r", ExpiresAt: now.Add(-time.Minute)})
			tx.PutIdempotency(store.IdempotencyRecord{Path: "p", Key: "live-" + id, RequestHash: "h", SessionID: "elsewhere", RunID: "r", ExpiresAt: now.Add(time.Hour)})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	out, err := st.Prune(ctx, store.Retention{Now: now.Add(2 * time.Hour), Events: 24 * time.Hour, Fleet: time.Hour})
	want := store.Pruned{Events: 3 * sessions, FleetEvents: sessions, IdempotencyKeys: 2 * sessions}
	if err != nil || out != want {
		t.Fatalf("prune: %+v %v, want %+v", out, err, want)
	}
	if head, pruned, err := st.FleetWatermark(ctx); err != nil || head != sessions || pruned != sessions {
		t.Fatalf("watermark: head %d pruned %d %v", head, pruned, err)
	}
	for i := 0; i < sessions; i++ {
		s, err := st.GetSession(ctx, fmt.Sprintf("s%d", i))
		if err != nil || s.PrunedThroughSeq != 3 {
			t.Fatalf("session %d: %+v %v", i, s, err)
		}
	}
	out, err = st.Prune(ctx, store.Retention{Now: now, Sessions: 24 * time.Hour})
	if err != nil || out.Sessions != sessions {
		t.Fatalf("session prune: %+v %v", out, err)
	}
}

// TestOnlyTheKeyRaceIsRetried: a unique violation is run again only when a
// race explains it. Two sessions taking one idempotency key is one; the
// loser then finds the winner's record. A duplicate message is a bug that
// would fail the same way every time.
func TestOnlyTheKeyRaceIsRetried(t *testing.T) {
	st := pgtest.Open(t)
	defer st.Close()
	ctx := context.Background()
	for _, id := range []string{"a", "b"} {
		if err := st.WithSession(ctx, id, func(tx store.SessionTx) error { tx.PutSession(newSession(id)); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	rec := func(session string) store.IdempotencyRecord {
		return store.IdempotencyRecord{Principal: "p", Path: "POST /x", Key: "k", RequestHash: "h", SessionID: session, RunID: "r", ExpiresAt: time.Now().Add(time.Hour)}
	}
	attempts, winner := 0, ""
	err := st.WithSession(ctx, "b", func(tx store.SessionTx) error {
		attempts++
		found, err := tx.Idempotency("p", "POST /x", "k")
		if err == nil {
			winner = found.SessionID
			return nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return err
		}
		// Another session takes the key between the look and the put.
		if err := st.WithSession(ctx, "a", func(other store.SessionTx) error { other.PutIdempotency(rec("a")); return nil }); err != nil {
			return err
		}
		tx.PutIdempotency(rec("b"))
		return nil
	})
	if err != nil || attempts != 2 || winner != "a" {
		t.Fatalf("the key race: %d attempts, winner %q, %v", attempts, winner, err)
	}

	attempts = 0
	message := store.Message{Seq: 1, Message: agui.Message{ID: "m", Role: "user"}}
	err = st.WithSession(ctx, "a", func(tx store.SessionTx) error {
		attempts++
		if err := tx.InsertMessage(message, ""); err != nil {
			return err
		}
		return tx.InsertMessage(message, "")
	})
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || pg.Code != "23505" || attempts != 1 {
		t.Fatalf("a duplicate message: %d attempts, %v", attempts, err)
	}
}

// TestIdempotencyFollowsTheClock: keys expire by the clock that set their
// expiry, the store's, not the database's.
func TestIdempotencyFollowsTheClock(t *testing.T) {
	url, schema := pgtest.Schema(t)
	now := time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	st, err := postgres.Open(ctx, url, postgres.Options{Schema: schema, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	storetest.IdempotencyClock(t, st, &now)
}

// TestListenBackoff: the listener waits longer after each failure in a row,
// up to half a minute, and never the same time exactly.
func TestListenBackoff(t *testing.T) {
	for failures, limit := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second} {
		seen := map[time.Duration]bool{}
		for i := 0; i < 50; i++ {
			d := postgres.ListenBackoff(failures)
			if d < limit/2 || d > limit {
				t.Fatalf("after %d failures the wait is %v, want %v to %v", failures, d, limit/2, limit)
			}
			seen[d] = true
		}
		if len(seen) < 2 {
			t.Fatalf("after %d failures the wait has no jitter", failures)
		}
	}
	if d := postgres.ListenBackoff(1000); d > 30*time.Second {
		t.Fatalf("after many failures the wait is %v", d)
	}
}
