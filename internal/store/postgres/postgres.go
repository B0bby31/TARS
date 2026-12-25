// Package postgres is the PostgreSQL store: resources, the per-session event
// log, the fleet feed and the command queue between replicas.
//
// The session row is the lock for everything ordered within a session, and
// sequence numbers come from counters under that lock, so they are allocated
// in commit order. Wake-ups travel over LISTEN/NOTIFY outside the write
// transaction and are only hints; every reader also polls.
package postgres

import (
	"context"
	"crypto/rand"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"io/fs"
	"log/slog"
	mrand "math/rand/v2"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"github.com/b0bby31/tars/internal/store"
)

//go:embed migrations/*.sql
var migrations embed.FS

const (
	// versionTable keeps this schema's migrations apart from the task API's.
	versionTable = "tars_schema_version"
	// wakeChannel carries wake-ups between replicas; a schema of its own
	// gets a channel of its own.
	wakeChannel = "tars_wake"
)

// Rows one prune transaction removes at most: sessions with all that hangs
// off them, and rows of the other kinds. Variables so that tests can shrink
// them.
var (
	pruneSessionBatch = 100
	pruneRowBatch     = 5000
)

// Options tunes a Store.
type Options struct {
	// Schema, when set, is the schema to work in; it is created if missing.
	// Tests use it to stay apart.
	Schema string
	Logger *slog.Logger
	// Now is the clock idempotency keys expire by, the one their expiry was
	// computed with. The default is time.Now.
	Now func() time.Time
}

// Store is a store.Store on PostgreSQL.
type Store struct {
	pool *pgxpool.Pool
	hub  *store.Hub
	log  *slog.Logger
	// id tells this replica's notifications from the others'.
	id      string
	channel string
	now     func() time.Time
	// scope is the schema, which advisory locks are keyed by: they are
	// database-wide, and two schemas must not share them.
	scope                  string
	admissionKey, pruneKey int64

	// admitGate lets one admission at a time use admitConn, the connection
	// that holds the admission lock. It is not from the pool: what runs under
	// the lock needs the pool, and would wait for ever on one whose
	// connections are all held by admissions.
	admitGate chan struct{}
	admitConn *pgx.Conn
	closed    bool
	connCfg   *pgx.ConnConfig

	notify chan string
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

var _ store.Store = (*Store)(nil)

// Open connects, applies the migrations and starts the wake-up listener.
func Open(ctx context.Context, databaseURL string, opts Options) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database URL: %w", err)
	}
	if opts.Schema != "" {
		cfg.ConnConfig.RuntimeParams["search_path"] = pgx.Identifier{opts.Schema}.Sanitize()
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	if opts.Schema != "" {
		// IF NOT EXISTS does not stop two creators from colliding.
		var pg *pgconn.PgError
		_, err := pool.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{opts.Schema}.Sanitize())
		if errors.As(err, &pg) && (pg.Code == "23505" || pg.Code == "42P06") {
			err = nil
		}
		if err != nil {
			pool.Close()
			return nil, fmt.Errorf("create schema: %w", err)
		}
	}
	if err := migrate(ctx, pool, opts.Schema); err != nil {
		pool.Close()
		return nil, err
	}
	var id [6]byte
	_, _ = rand.Read(id[:])
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	// The schema in use, also when the URL chose it.
	var scope *string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&scope); err != nil {
		pool.Close()
		return nil, fmt.Errorf("read schema: %w", err)
	}
	if scope == nil {
		scope = &opts.Schema
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	run, cancel := context.WithCancel(context.Background())
	st := &Store{
		pool: pool, hub: store.NewHub(), log: logger, id: hex.EncodeToString(id[:]), channel: wakeChannel, now: now,
		scope: *scope, admissionKey: lockKey("admission", *scope), pruneKey: lockKey("prune", *scope),
		admitGate: make(chan struct{}, 1), connCfg: cfg.ConnConfig.Copy(),
		notify: make(chan string, 1024), cancel: cancel,
	}
	if opts.Schema != "" {
		st.channel += "_" + opts.Schema
	}
	st.wg.Add(2)
	go st.listen(run, cfg.ConnConfig.Copy())
	go st.notifier(run)
	return st, nil
}

// lockKey is the advisory lock for one purpose in one schema.
func lockKey(purpose, schema string) int64 {
	h := fnv.New64a()
	h.Write([]byte("tars-" + purpose + "/" + schema))
	return int64(h.Sum64())
}

func migrate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	files, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return err
	}
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	// Replicas that start together take turns, schema by schema.
	locker, err := lock.NewPostgresSessionLocker(lock.WithLockTimeout(1, 120), lock.WithLockID(lockKey("migrate", schema)))
	if err != nil {
		return err
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, files, goose.WithTableName(versionTable), goose.WithSessionLocker(locker))
	if err != nil {
		return fmt.Errorf("prepare migrations: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}
	return nil
}

// Close implements store.Store.
func (st *Store) Close() {
	st.cancel()
	st.wg.Wait()
	st.admitGate <- struct{}{}
	st.closed = true
	st.dropAdmissionConn()
	<-st.admitGate
	st.pool.Close()
}

// Subscribe implements store.Store.
func (st *Store) Subscribe(topic string) (<-chan struct{}, func()) { return st.hub.Subscribe(topic) }

// Wake implements store.Store.
func (st *Store) Wake(topic string) { st.wake([]string{topic}) }

// wake wakes this replica's subscribers at once and hands the hint to the
// notifier for the others.
func (st *Store) wake(topics []string) {
	for _, topic := range topics {
		st.hub.Wake(topic)
		select {
		case st.notify <- topic:
		default:
			// The notifier is behind. Readers on other replicas poll.
		}
	}
}

// notifier sends wake-ups to other replicas, outside any write transaction:
// a transaction that issues NOTIFY takes a database-wide lock at commit.
func (st *Store) notifier(ctx context.Context) {
	defer st.wg.Done()
	for {
		var topic string
		select {
		case <-ctx.Done():
			return
		case topic = <-st.notify:
		}
		// Gather what has piled up, once each.
		pending := map[string]bool{topic: true}
	gather:
		for len(pending) < 256 {
			select {
			case more := <-st.notify:
				pending[more] = true
			default:
				break gather
			}
		}
		batch := &pgx.Batch{}
		for topic := range pending {
			// NOTIFY payloads are capped near 8 kB; topics are far smaller.
			batch.Queue("SELECT pg_notify($1, $2)", st.channel, st.id+" "+topic)
		}
		if err := st.pool.SendBatch(ctx, batch).Close(); err != nil && ctx.Err() == nil {
			st.log.Warn("wake-up not sent", "error", err)
		}
	}
}

// listen holds the dedicated LISTEN connection. Notifications sent while it
// is down are lost, so after every reconnect all subscribers look again.
func (st *Store) listen(ctx context.Context, cfg *pgx.ConnConfig) {
	defer st.wg.Done()
	failures := 0
	for ctx.Err() == nil {
		err := func() error {
			conn, err := pgx.ConnectConfig(ctx, cfg)
			if err != nil {
				return err
			}
			defer conn.Close(context.WithoutCancel(ctx))
			if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{st.channel}.Sanitize()); err != nil {
				return err
			}
			st.hub.WakeAll()
			failures = 0
			for {
				n, err := conn.WaitForNotification(ctx)
				if err != nil {
					return err
				}
				if len(n.Payload) > len(st.id) && n.Payload[:len(st.id)] != st.id {
					st.hub.Wake(n.Payload[len(st.id)+1:])
				}
			}
		}()
		if ctx.Err() != nil {
			return
		}
		st.log.Warn("wake-up listener lost its connection", "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(listenBackoff(failures)):
		}
		failures++
	}
}

// listenBackoff is how long the listener waits before reconnecting after a
// number of failures in a row: from a second, doubling to half a minute,
// and up to half of it less at random so that replicas do not return to a
// recovering database together.
func listenBackoff(failures int) time.Duration {
	d := time.Second << min(failures, 5)
	if d > 30*time.Second {
		d = 30 * time.Second
	}
	return d/2 + mrand.N(d/2+1)
}

// retryable reports whether a failed transaction may simply be run again.
func retryable(err error) bool {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) {
		return false
	}
	switch pg.Code {
	case "40001", "40P01": // serialization failure, deadlock
		return true
	case "23505":
		// The one unique violation a race explains: two sessions took the
		// same idempotency key at once. Run again, the loser finds the
		// winner's record. Any other is a bug that would only repeat.
		return pg.ConstraintName == "idempotency_keys_pkey"
	}
	return false
}

// WithAdmission implements store.Store with a session-level advisory lock on
// a connection of its own.
func (st *Store) WithAdmission(ctx context.Context, fn func() error) error {
	select {
	case st.admitGate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-st.admitGate }()
	conn, err := st.lockAdmission(ctx)
	if err != nil {
		return err
	}
	defer func() {
		unlock, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if _, err := conn.Exec(unlock, "SELECT pg_advisory_unlock($1)", st.admissionKey); err != nil {
			// Closing the connection releases the lock as well.
			st.dropAdmissionConn()
		}
	}()
	return fn()
}

// lockAdmission takes the admission lock on the admission connection,
// connecting first when there is none. A connection that went away while
// idle is replaced once. The caller holds admitGate.
func (st *Store) lockAdmission(ctx context.Context) (*pgx.Conn, error) {
	if st.closed {
		return nil, errors.New("store is closed")
	}
	for attempt := 1; ; attempt++ {
		fresh := st.admitConn == nil
		if fresh {
			conn, err := pgx.ConnectConfig(ctx, st.connCfg)
			if err != nil {
				return nil, fmt.Errorf("connect for admission: %w", err)
			}
			st.admitConn = conn
		}
		_, err := st.admitConn.Exec(ctx, "SELECT pg_advisory_lock($1)", st.admissionKey)
		if err == nil {
			return st.admitConn, nil
		}
		st.dropAdmissionConn()
		if fresh || attempt == 2 || ctx.Err() != nil {
			return nil, err
		}
	}
}

func (st *Store) dropAdmissionConn() {
	if st.admitConn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = st.admitConn.Close(ctx)
		st.admitConn = nil
	}
}

// errPruneBusy stops a prune that found another replica pruning.
var errPruneBusy = errors.New("another replica is pruning")

// Prune implements store.Store. It works in batches, each a transaction of
// its own, so that no lock is held for long: not the sessions' and least of
// all the fleet counter's, which every fleet-visible change waits for.
func (st *Store) Prune(ctx context.Context, r store.Retention) (store.Pruned, error) {
	var out store.Pruned
	// step removes one batch and reports whether there may be more.
	batches := func(step func(tx pgx.Tx, got *store.Pruned) (more bool, err error)) error {
		for {
			var got store.Pruned
			more, err := st.pruneBatch(ctx, &got, step)
			if err != nil {
				return err
			}
			out.Sessions += got.Sessions
			out.Events += got.Events
			out.FleetEvents += got.FleetEvents
			out.IdempotencyKeys += got.IdempotencyKeys
			if !more {
				return nil
			}
		}
	}
	err := func() error {
		if r.Sessions > 0 {
			// A key outlives its session only to answer a replay with a
			// conflict, so the keys go with the session they point at.
			err := batches(func(tx pgx.Tx, got *store.Pruned) (bool, error) {
				err := tx.QueryRow(ctx, `
					WITH gone AS (
						DELETE FROM sessions WHERE session_id IN (
							SELECT session_id FROM sessions WHERE status = 'closed' AND closed_at < $1 LIMIT $2)
						RETURNING session_id),
					keys AS (DELETE FROM idempotency_keys k USING gone g WHERE k.session_id = g.session_id RETURNING 1)
					SELECT (SELECT count(*) FROM gone), (SELECT count(*) FROM keys)`,
					r.Now.Add(-r.Sessions), pruneSessionBatch).Scan(&got.Sessions, &got.IdempotencyKeys)
				return got.Sessions == int64(pruneSessionBatch), err
			})
			if err != nil {
				return err
			}
		}
		if r.Events > 0 {
			err := batches(func(tx pgx.Tx, got *store.Pruned) (bool, error) {
				// The session rows are locked first, as every writer does.
				var sessions int64
				err := tx.QueryRow(ctx, `
					WITH pruned AS (
						UPDATE sessions SET pruned_through_seq = next_seq - 1
						WHERE session_id IN (
							SELECT session_id FROM sessions
							WHERE status = 'closed' AND closed_at < $1 AND pruned_through_seq < next_seq - 1
							ORDER BY session_id LIMIT $2 FOR UPDATE)
						RETURNING session_id, pruned_through_seq),
					gone AS (
						DELETE FROM session_events e USING pruned p
						WHERE e.session_id = p.session_id AND e.seq <= p.pruned_through_seq RETURNING 1)
					SELECT (SELECT count(*) FROM pruned), (SELECT count(*) FROM gone)`,
					r.Now.Add(-r.Events), pruneSessionBatch).Scan(&sessions, &got.Events)
				return sessions == int64(pruneSessionBatch), err
			})
			if err != nil {
				return err
			}
		}
		if r.Fleet > 0 {
			err := batches(func(tx pgx.Tx, got *store.Pruned) (bool, error) {
				// Only a prefix of the feed goes: the lowest rows, up to the
				// first one young enough to keep. Ages need not rise with
				// seq, and a row removed from behind a kept one would be a
				// hole that pruned_through_seq claims is not there.
				var through int64
				err := tx.QueryRow(ctx, `
					WITH batch AS (SELECT seq, created_at FROM fleet_events ORDER BY seq LIMIT $2),
					gone AS (
						DELETE FROM fleet_events
						WHERE seq IN (SELECT seq FROM batch)
						  AND seq < COALESCE((SELECT MIN(seq) FROM batch WHERE created_at >= $1), 9223372036854775807)
						RETURNING seq)
					SELECT count(*), COALESCE(MAX(seq), 0) FROM gone`,
					r.Now.Add(-r.Fleet), pruneRowBatch).Scan(&got.FleetEvents, &through)
				if err != nil || got.FleetEvents == 0 {
					return false, err
				}
				// Last, so the counter is locked only for the moment before
				// commit. Writers add above what was removed and need not wait.
				_, err = tx.Exec(ctx, `UPDATE fleet_counter SET pruned_through_seq = GREATEST(pruned_through_seq, $1)`, through)
				return got.FleetEvents == int64(pruneRowBatch), err
			})
			if err != nil {
				return err
			}
		}
		return batches(func(tx pgx.Tx, got *store.Pruned) (bool, error) {
			tag, err := tx.Exec(ctx, `
				DELETE FROM idempotency_keys WHERE (principal, path, key) IN (
					SELECT principal, path, key FROM idempotency_keys WHERE expires_at <= $1 LIMIT $2)`,
				r.Now, pruneRowBatch)
			got.IdempotencyKeys = tag.RowsAffected()
			return got.IdempotencyKeys == int64(pruneRowBatch), err
		})
	}()
	if errors.Is(err, errPruneBusy) {
		err = nil
	}
	return out, err
}

// pruneBatch runs one step of a prune in a transaction, under the lock that
// keeps two replicas from pruning at once.
func (st *Store) pruneBatch(ctx context.Context, got *store.Pruned, step func(tx pgx.Tx, got *store.Pruned) (bool, error)) (bool, error) {
	tx, err := st.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	var mine bool
	if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock($1)", st.pruneKey).Scan(&mine); err != nil {
		return false, err
	}
	if !mine {
		return false, errPruneBusy
	}
	more, err := step(tx, got)
	if err != nil {
		*got = store.Pruned{}
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		*got = store.Pruned{}
		return false, err
	}
	return more, nil
}
