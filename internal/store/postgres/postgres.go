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
	// admissionLock is the advisory lock that serialises admission.
	admissionLock = 0x54415253_41444d49 // "TARSADMI"
	// pruneLock keeps two replicas from pruning at once.
	pruneLock = 0x54415253_5052554e // "TARSPRUN"
)

// Options tunes a Store.
type Options struct {
	// Schema, when set, is the schema to work in; it is created if missing.
	// Tests use it to stay apart.
	Schema string
	Logger *slog.Logger
}

// Store is a store.Store on PostgreSQL.
type Store struct {
	pool *pgxpool.Pool
	hub  *store.Hub
	log  *slog.Logger
	// id tells this replica's notifications from the others'.
	id      string
	channel string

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
	run, cancel := context.WithCancel(context.Background())
	st := &Store{pool: pool, hub: store.NewHub(), log: logger, id: hex.EncodeToString(id[:]), channel: wakeChannel, notify: make(chan string, 1024), cancel: cancel}
	if opts.Schema != "" {
		st.channel += "_" + opts.Schema
	}
	st.wg.Add(2)
	go st.listen(run, cfg.ConnConfig.Copy())
	go st.notifier(run)
	return st, nil
}

func migrate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	files, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return err
	}
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	// Replicas that start together take turns, schema by schema.
	h := fnv.New64a()
	h.Write([]byte("tars-migrate/" + schema))
	lockID := int64(h.Sum64())
	locker, err := lock.NewPostgresSessionLocker(lock.WithLockTimeout(1, 120), lock.WithLockID(lockID))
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
		case <-time.After(time.Second):
		}
	}
}

// retryable reports whether a failed transaction may simply be run again.
func retryable(err error) bool {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) {
		return false
	}
	switch pg.Code {
	case "40001", "40P01", "23505": // serialization failure, deadlock, unique violation
		return true
	}
	return false
}

// WithAdmission implements store.Store with a session-level advisory lock.
func (st *Store) WithAdmission(ctx context.Context, fn func() error) error {
	conn, err := st.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", int64(admissionLock)); err != nil {
		return err
	}
	defer func() {
		if _, err := conn.Exec(context.WithoutCancel(ctx), "SELECT pg_advisory_unlock($1)", int64(admissionLock)); err != nil {
			// A connection that could not unlock must not go back to the pool.
			_ = conn.Conn().Close(context.WithoutCancel(ctx))
		}
	}()
	return fn()
}

// Prune implements store.Store.
func (st *Store) Prune(ctx context.Context, r store.Retention) (store.Pruned, error) {
	var out store.Pruned
	tx, err := st.pool.Begin(ctx)
	if err != nil {
		return out, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	var mine bool
	if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock($1)", int64(pruneLock)).Scan(&mine); err != nil || !mine {
		return out, err
	}
	count := func(dst *int64, sql string, args ...any) error {
		tag, err := tx.Exec(ctx, sql, args...)
		*dst = tag.RowsAffected()
		return err
	}
	if r.Sessions > 0 {
		if err := count(&out.Sessions, `DELETE FROM sessions WHERE status = 'closed' AND closed_at < $1`, r.Now.Add(-r.Sessions)); err != nil {
			return out, err
		}
	}
	if r.Events > 0 {
		// The session rows are locked first, as every writer does.
		err := count(&out.Events, `
			WITH pruned AS (
				UPDATE sessions SET pruned_through_seq = next_seq - 1
				WHERE session_id IN (
					SELECT session_id FROM sessions
					WHERE status = 'closed' AND closed_at < $1 AND pruned_through_seq < next_seq - 1
					ORDER BY session_id FOR UPDATE)
				RETURNING session_id, pruned_through_seq)
			DELETE FROM session_events e USING pruned p
			WHERE e.session_id = p.session_id AND e.seq <= p.pruned_through_seq`, r.Now.Add(-r.Events))
		if err != nil {
			return out, err
		}
	}
	if r.Fleet > 0 {
		err := count(&out.FleetEvents, `
			WITH counter AS (SELECT head_seq FROM fleet_counter FOR UPDATE),
			gone AS (DELETE FROM fleet_events WHERE created_at < $1 RETURNING seq),
			moved AS (
				UPDATE fleet_counter SET pruned_through_seq = GREATEST(pruned_through_seq, (SELECT COALESCE(MAX(seq), 0) FROM gone))
				WHERE EXISTS (SELECT 1 FROM counter))
			SELECT 1 FROM gone`, r.Now.Add(-r.Fleet))
		if err != nil {
			return out, err
		}
	}
	if err := count(&out.IdempotencyKeys, `DELETE FROM idempotency_keys WHERE expires_at <= $1`, r.Now); err != nil {
		return out, err
	}
	return out, tx.Commit(ctx)
}
