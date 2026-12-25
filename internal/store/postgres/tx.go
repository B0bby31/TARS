package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// maxAttempts bounds how often a transaction that lost a race is run again.
const maxAttempts = 6

// WithSession implements store.Store.
func (st *Store) WithSession(ctx context.Context, sessionID string, fn func(store.SessionTx) error) error {
	for attempt := 1; ; attempt++ {
		topics, err := st.withSession(ctx, sessionID, fn)
		if err == nil {
			st.wake(topics)
			return nil
		}
		if !retryable(err) || attempt == maxAttempts {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt) * 5 * time.Millisecond):
		}
	}
}

func (st *Store) withSession(ctx context.Context, sessionID string, fn func(store.SessionTx) error) ([]string, error) {
	tx, err := st.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))

	t := &sessionTx{ctx: ctx, tx: tx, id: sessionID, nextSeq: 1, now: st.now()}
	lock := func() error {
		s, err := scanSession(tx.QueryRow(ctx, `SELECT `+sessionColumns+` FROM sessions WHERE session_id = $1 FOR UPDATE`, sessionID))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		t.session = s
		return err
	}
	if err := lock(); err != nil {
		return nil, err
	}
	if t.session == nil {
		// There is no row to lock yet, so creation is serialised by an
		// advisory lock on the id, and the row looked for again under it.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "tars-session/"+st.scope+"/"+sessionID); err != nil {
			return nil, err
		}
		if err := lock(); err != nil {
			return nil, err
		}
	}
	if t.session != nil {
		t.exists, t.nextSeq = true, t.session.NextSeq
	}

	if err := fn(t); err != nil {
		return nil, err
	}
	if t.err != nil {
		return nil, t.err
	}
	topics, err := t.commit()
	if err != nil {
		return nil, err
	}
	return topics, tx.Commit(ctx)
}

// sessionTx is a store.SessionTx. Rows other than the session, the events
// and the fleet events are written as they are put; those three are written
// by commit, the fleet counter last, so its lock is held as briefly as
// possible.
type sessionTx struct {
	ctx context.Context
	tx  pgx.Tx
	id  string
	// now is the store's clock when the transaction began; idempotency keys
	// expire by it, not by the database's, since it set their expiry.
	now time.Time
	// err is the first failure of a method that cannot return one.
	err error

	session *store.Session
	exists  bool // the row existed when the transaction began
	put     bool
	nextSeq int64
	events  []store.Event
	fleet   []stagedFleet
	// commands is set when a command was queued, to wake its reader.
	commands bool
}

type stagedFleet struct {
	typ   string
	build func(seq int64) json.RawMessage
}

func (t *sessionTx) fail(err error) {
	if t.err == nil && err != nil {
		t.err = err
	}
}

func (t *sessionTx) exec(sql string, args ...any) {
	if t.err != nil {
		return
	}
	_, err := t.tx.Exec(t.ctx, sql, args...)
	t.fail(err)
}

func (t *sessionTx) Session() *store.Session { return t.session }

func (t *sessionTx) PutSession(s *store.Session) { t.session, t.put = s, true }

func (t *sessionTx) Run(runID string) (*store.Run, error) {
	if t.err != nil {
		return nil, t.err
	}
	r, err := scanRun(t.tx.QueryRow(t.ctx, `SELECT `+runColumns+` FROM runs WHERE session_id = $1 AND run_id = $2`, t.id, runID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, store.ErrNotFound
	}
	return r, err
}

func (t *sessionTx) PutRun(r *store.Run) {
	t.exec(`
		INSERT INTO runs (`+runColumns+`) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)
		ON CONFLICT (session_id, run_id) DO UPDATE SET
			status = EXCLUDED.status, start_seq = EXCLUDED.start_seq, outcome = EXCLUDED.outcome, result = EXCLUDED.result,
			usage = EXCLUDED.usage, error = EXCLUDED.error, started_at = EXCLUDED.started_at, finished_at = EXCLUDED.finished_at,
			deadline_at = EXCLUDED.deadline_at, cancel_requested_at = EXCLUDED.cancel_requested_at`,
		t.id, r.ID, r.Ordinal, r.ParentRunID, string(r.Status), r.StartSeq, jsonOrNull(r.Outcome), rawOrNull(r.Result),
		jsonOrNull(r.Usage), jsonOrNull(r.Error), r.CreatedAt, r.StartedAt, r.FinishedAt, r.RequestHash, rawOrNull(r.Input),
		r.DeadlineAt, r.CancelRequestedAt)
}

func (t *sessionTx) AppendEvent(runID string, typ agui.EventType, payload json.RawMessage) int64 {
	seq := t.nextSeq
	t.nextSeq++
	t.events = append(t.events, store.Event{SessionID: t.id, Seq: seq, RunID: runID, Type: typ, Payload: payload})
	return seq
}

func (t *sessionTx) MessageIndex() ([]store.MessageRef, error) {
	if t.err != nil {
		return nil, t.err
	}
	rows, err := t.tx.Query(t.ctx, `SELECT message_id, role, tool_call_id, call_ids FROM session_messages WHERE session_id = $1 ORDER BY position`, t.id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (store.MessageRef, error) {
		var ref store.MessageRef
		err := row.Scan(&ref.ID, &ref.Role, &ref.ToolCallID, &ref.CallIDs)
		if len(ref.CallIDs) == 0 {
			ref.CallIDs = nil
		}
		return ref, err
	})
}

func (t *sessionTx) InsertMessage(m store.Message, after string) error {
	if t.err != nil {
		return t.err
	}
	var position int64
	if after == "" {
		if err := t.tx.QueryRow(t.ctx, `SELECT COALESCE(MAX(position), 0) + 1 FROM session_messages WHERE session_id = $1`, t.id).Scan(&position); err != nil {
			return err
		}
	} else {
		err := t.tx.QueryRow(t.ctx, `SELECT position + 1 FROM session_messages WHERE session_id = $1 AND message_id = $2`, t.id, after).Scan(&position)
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return err
		}
		if _, err := t.tx.Exec(t.ctx, `UPDATE session_messages SET position = position + 1 WHERE session_id = $1 AND position >= $2`, t.id, position); err != nil {
			return err
		}
	}
	raw, err := json.Marshal(m.Message)
	if err != nil {
		return err
	}
	ref := store.RefOf(m.Message)
	_, err = t.tx.Exec(t.ctx, `
		INSERT INTO session_messages (session_id, message_id, position, seq, run_id, role, tool_call_id, call_ids, message)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
		t.id, ref.ID, position, m.Seq, m.RunID, ref.Role, ref.ToolCallID, textArray(ref.CallIDs), string(raw))
	return err
}

func (t *sessionTx) UpdateMessage(id string, mutate func(*agui.Message)) error {
	if t.err != nil {
		return t.err
	}
	var raw []byte
	err := t.tx.QueryRow(t.ctx, `SELECT message FROM session_messages WHERE session_id = $1 AND message_id = $2`, t.id, id).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.ErrNotFound
	}
	if err != nil {
		return err
	}
	var m agui.Message
	if err := json.Unmarshal(raw, &m); err != nil {
		return err
	}
	mutate(&m)
	if raw, err = json.Marshal(m); err != nil {
		return err
	}
	ref := store.RefOf(m)
	_, err = t.tx.Exec(t.ctx, `UPDATE session_messages SET message = $3, role = $4, tool_call_id = $5, call_ids = $6 WHERE session_id = $1 AND message_id = $2`,
		t.id, id, string(raw), ref.Role, ref.ToolCallID, textArray(ref.CallIDs))
	return err
}

func (t *sessionTx) Messages() ([]store.Message, error) {
	if t.err != nil {
		return nil, t.err
	}
	return queryMessages(t.ctx, t.tx, t.id)
}

func (t *sessionTx) PutCommand(c store.Command) {
	t.commands = true
	t.exec(`INSERT INTO session_commands (command_id, session_id, kind, run_id, payload, created_at) VALUES ($1,$2,$3,$4,$5,$6)`,
		c.ID, t.id, c.Kind, c.RunID, rawOrNull(c.Payload), c.CreatedAt)
}

func (t *sessionTx) Commands() ([]store.Command, error) {
	if t.err != nil {
		return nil, t.err
	}
	rows, err := t.tx.Query(t.ctx, `SELECT command_id, session_id, kind, run_id, payload, created_at FROM session_commands WHERE session_id = $1 ORDER BY created_at, command_id`, t.id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (store.Command, error) {
		var c store.Command
		var payload []byte
		err := row.Scan(&c.ID, &c.SessionID, &c.Kind, &c.RunID, &payload, &c.CreatedAt)
		c.Payload, c.CreatedAt = payload, c.CreatedAt.UTC()
		return c, err
	})
}

func (t *sessionTx) DeleteCommand(id string) {
	t.exec(`DELETE FROM session_commands WHERE command_id = $1 AND session_id = $2`, id, t.id)
}

func (t *sessionTx) PutInterrupt(i *store.Interrupt) {
	t.exec(`
		INSERT INTO interrupts (`+interruptColumns+`) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
		ON CONFLICT (session_id, interrupt_id) DO UPDATE SET
			status = EXCLUDED.status, resolved_at = EXCLUDED.resolved_at, resolved_by_run = EXCLUDED.resolved_by_run,
			resolved_by = EXCLUDED.resolved_by, expires_at = EXCLUDED.expires_at, interrupt = EXCLUDED.interrupt,
			agent_request_id = EXCLUDED.agent_request_id, options = EXCLUDED.options`,
		t.id, i.ID, i.RunID, jsonOrNull(i.Interrupt), i.AgentRequestID, rawOrNull(i.Options), i.Status, i.CreatedAt,
		i.ExpiresAt, i.ResolvedAt, i.ResolvedByRun, i.ResolvedBy)
}

func (t *sessionTx) Interrupts(status string) ([]*store.Interrupt, error) {
	if t.err != nil {
		return nil, t.err
	}
	rows, err := t.tx.Query(t.ctx, `SELECT `+interruptColumns+` FROM interrupts WHERE session_id = $1 AND ($2 = '' OR status = $2) ORDER BY created_at, interrupt_id`, t.id, status)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*store.Interrupt, error) { return scanInterrupt(row) })
}

func (t *sessionTx) PutView(v *store.View) {
	var metadata []byte
	if v.Metadata != nil {
		var err error
		if metadata, err = json.Marshal(v.Metadata); err != nil {
			t.fail(err)
			return
		}
	}
	t.exec(`
		INSERT INTO views (`+viewColumns+`) VALUES ($1,$2,$3,$4,$5,$6,$7)
		ON CONFLICT (session_id, view_id) DO UPDATE SET status = EXCLUDED.status, metadata = EXCLUDED.metadata, announced = EXCLUDED.announced`,
		t.id, v.ID, v.Kind, v.Status, metadata, v.Announced, v.CreatedAt)
}

func (t *sessionTx) Views() ([]*store.View, error) {
	if t.err != nil {
		return nil, t.err
	}
	rows, err := t.tx.Query(t.ctx, `SELECT `+viewColumns+` FROM views WHERE session_id = $1 ORDER BY created_at, view_id`, t.id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*store.View, error) { return scanView(row) })
}

func (t *sessionTx) PutArtifact(a *store.Artifact) {
	t.exec(`
		INSERT INTO artifacts (`+artifactColumns+`) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		ON CONFLICT (session_id, artifact_id) DO UPDATE SET status = EXCLUDED.status, run_id = EXCLUDED.run_id`,
		t.id, a.ID, a.RunID, a.Name, a.MimeType, a.SizeBytes, a.SHA256, a.Status, a.CreatedAt)
}

func (t *sessionTx) Artifacts() ([]*store.Artifact, error) {
	if t.err != nil {
		return nil, t.err
	}
	rows, err := t.tx.Query(t.ctx, `SELECT `+artifactColumns+` FROM artifacts WHERE session_id = $1 ORDER BY created_at, artifact_id`, t.id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*store.Artifact, error) { return scanArtifact(row) })
}

func (t *sessionTx) AppendFleet(typ string, build func(seq int64) json.RawMessage) {
	t.fleet = append(t.fleet, stagedFleet{typ: typ, build: build})
}

func (t *sessionTx) Idempotency(principal, path, key string) (*store.IdempotencyRecord, error) {
	if t.err != nil {
		return nil, t.err
	}
	rec := store.IdempotencyRecord{Principal: principal, Path: path, Key: key}
	err := t.tx.QueryRow(t.ctx, `SELECT request_hash, session_id, run_id, expires_at FROM idempotency_keys WHERE principal = $1 AND path = $2 AND key = $3 AND expires_at > $4`,
		principal, path, key, t.now).Scan(&rec.RequestHash, &rec.SessionID, &rec.RunID, &rec.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, store.ErrNotFound
	}
	return &rec, err
}

func (t *sessionTx) PutIdempotency(rec store.IdempotencyRecord) {
	// An expired record with the same key gives way; a live one is a
	// conflict the caller has already looked for, so losing a race here
	// fails the transaction and it is run again.
	t.exec(`DELETE FROM idempotency_keys WHERE principal = $1 AND path = $2 AND key = $3 AND expires_at <= $4`, rec.Principal, rec.Path, rec.Key, t.now)
	t.exec(`INSERT INTO idempotency_keys (principal, path, key, request_hash, session_id, run_id, expires_at) VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		rec.Principal, rec.Path, rec.Key, rec.RequestHash, rec.SessionID, rec.RunID, rec.ExpiresAt)
}

func (t *sessionTx) Parent(id string) (*store.Session, int, error) {
	if t.err != nil {
		return nil, 0, t.err
	}
	parent, err := scanSession(t.tx.QueryRow(t.ctx, `SELECT `+sessionColumns+` FROM sessions WHERE session_id = $1 FOR UPDATE`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, 0, store.ErrNotFound
	}
	if err != nil {
		return nil, 0, err
	}
	var n int
	err = t.tx.QueryRow(t.ctx, `SELECT count(*) FROM sessions WHERE parent_session_id = $1 AND status NOT IN ('closed', 'error')`, id).Scan(&n)
	return parent, n, err
}

// commit writes the session, the events and the fleet events, and returns
// the topics to wake.
func (t *sessionTx) commit() ([]string, error) {
	var topics []string
	s := t.session
	switch {
	case t.put:
		s.NextSeq = t.nextSeq
		if err := t.writeSession(s); err != nil {
			return nil, err
		}
		if s.Status == api.SessionStatusQueued {
			topics = append(topics, store.TopicAdmission)
		}
	case !t.exists:
		return nil, nil // nothing can exist without its session
	case len(t.events) > 0:
		s.NextSeq = t.nextSeq
		if _, err := t.tx.Exec(t.ctx, `UPDATE sessions SET next_seq = $2 WHERE session_id = $1`, t.id, t.nextSeq); err != nil {
			return nil, err
		}
	}
	if len(t.events) > 0 {
		seqs, runs, types, payloads := make([]int64, len(t.events)), make([]string, len(t.events)), make([]string, len(t.events)), make([]string, len(t.events))
		for i, ev := range t.events {
			seqs[i], runs[i], types[i], payloads[i] = ev.Seq, ev.RunID, string(ev.Type), string(ev.Payload)
		}
		_, err := t.tx.Exec(t.ctx, `
			INSERT INTO session_events (session_id, seq, run_id, type, payload)
			SELECT $1, u.seq, u.run_id, u.type, u.payload::json
			FROM unnest($2::bigint[], $3::text[], $4::text[], $5::text[]) AS u(seq, run_id, type, payload)`,
			t.id, seqs, runs, types, payloads)
		if err != nil {
			return nil, err
		}
		topics = append(topics, store.TopicSessionEvents(t.id))
	}
	if t.commands {
		topics = append(topics, store.TopicSessionCommands(t.id))
	}
	if len(t.fleet) > 0 {
		// Last, so the one row every fleet-visible change shares is locked
		// only for the moment before commit.
		var head int64
		if err := t.tx.QueryRow(t.ctx, `UPDATE fleet_counter SET head_seq = head_seq + $1 RETURNING head_seq`, len(t.fleet)).Scan(&head); err != nil {
			return nil, err
		}
		seqs, types, payloads := make([]int64, len(t.fleet)), make([]string, len(t.fleet)), make([]string, len(t.fleet))
		for i, f := range t.fleet {
			seqs[i] = head - int64(len(t.fleet)) + int64(i) + 1
			types[i], payloads[i] = f.typ, string(f.build(seqs[i]))
		}
		_, err := t.tx.Exec(t.ctx, `
			INSERT INTO fleet_events (seq, type, session_id, payload)
			SELECT u.seq, u.type, $1, u.payload::json FROM unnest($2::bigint[], $3::text[], $4::text[]) AS u(seq, type, payload)`,
			t.id, seqs, types, payloads)
		if err != nil {
			return nil, err
		}
		topics = append(topics, store.TopicFleet)
	}
	return topics, nil
}
