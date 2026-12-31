package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// exists fails with ErrNotFound when the session does not exist.
func (st *Store) exists(ctx context.Context, sessionID string) error {
	var one int
	err := st.pool.QueryRow(ctx, `SELECT 1 FROM sessions WHERE session_id = $1`, sessionID).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.ErrNotFound
	}
	return err
}

// GetSession implements store.Store.
func (st *Store) GetSession(ctx context.Context, sessionID string) (*store.Session, error) {
	s, err := scanSession(st.pool.QueryRow(ctx, `SELECT `+sessionColumns+` FROM sessions WHERE session_id = $1`, sessionID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, store.ErrNotFound
	}
	return s, err
}

// snapshot runs fn in one read-only snapshot, so that a list and the fleet
// watermark it is returned with describe the same moment.
func (st *Store) snapshot(ctx context.Context, fn func(tx pgx.Tx) error) error {
	tx, err := st.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// ListSessions implements store.Store.
func (st *Store) ListSessions(ctx context.Context, f store.SessionFilter, p store.Page) (items []*store.Session, fleetSeq int64, next string, err error) {
	after, afterID, has, err := store.DecodeTimeCursor(p.Cursor)
	if err != nil {
		return nil, 0, "", err
	}
	where, args := "TRUE", []any{}
	add := func(cond string, arg any) {
		args = append(args, arg)
		where += fmt.Sprintf(" AND "+cond, len(args))
	}
	if len(f.Statuses) > 0 {
		statuses := make([]string, len(f.Statuses))
		for i, s := range f.Statuses {
			statuses[i] = string(s)
		}
		add("status = ANY($%d)", statuses)
	}
	if f.Profile != "" {
		add("profile = $%d", f.Profile)
	}
	if f.ParentID != "" {
		add("parent_session_id = $%d", f.ParentID)
	}
	if f.Depth != nil {
		add("depth = $%d", *f.Depth)
	}
	if f.WorkspaceID != "" {
		add("workspace->>'workspaceId' = $%d", f.WorkspaceID)
	}
	if has {
		args = append(args, after, afterID)
		where += fmt.Sprintf(" AND (created_at, session_id) < ($%d, $%d)", len(args)-1, len(args))
	}
	limit := ""
	if p.Limit > 0 {
		limit = fmt.Sprintf(" LIMIT %d", p.Limit+1)
	}
	err = st.snapshot(ctx, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT head_seq FROM fleet_counter`).Scan(&fleetSeq); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT `+sessionColumns+` FROM sessions WHERE `+where+` ORDER BY created_at DESC, session_id DESC`+limit, args...)
		if err != nil {
			return err
		}
		items, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (*store.Session, error) { return scanSession(row) })
		return err
	})
	if err != nil {
		return nil, 0, "", err
	}
	if p.Limit > 0 && len(items) > p.Limit {
		items = items[:p.Limit]
		last := items[len(items)-1]
		next = store.EncodeTimeCursor(last.CreatedAt, last.ID)
	}
	return items, fleetSeq, next, nil
}

// CountSessions implements store.Store.
func (st *Store) CountSessions(ctx context.Context, statuses ...api.SessionStatus) (int, error) {
	names := make([]string, len(statuses))
	for i, s := range statuses {
		names[i] = string(s)
	}
	var n int
	err := st.pool.QueryRow(ctx, `SELECT count(*) FROM sessions WHERE status = ANY($1)`, names).Scan(&n)
	return n, err
}

func (st *Store) ids(ctx context.Context, sql string, args ...any) ([]string, error) {
	rows, err := st.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// QueuedSessions implements store.Store.
func (st *Store) QueuedSessions(ctx context.Context, limit int) ([]string, error) {
	return st.ids(ctx, `SELECT session_id FROM sessions WHERE status = 'queued' ORDER BY COALESCE(queued_at, created_at), session_id LIMIT $1`, nullableLimit(limit))
}

// DueSessions implements store.Store.
func (st *Store) DueSessions(ctx context.Context, now time.Time, limit int) ([]string, error) {
	return st.ids(ctx, `SELECT session_id FROM sessions WHERE next_deadline_at <= $1 ORDER BY next_deadline_at, session_id LIMIT $2`, now, nullableLimit(limit))
}

// nullableLimit turns "no limit" into LIMIT NULL.
func nullableLimit(limit int) any {
	if limit <= 0 {
		return nil
	}
	return limit
}

// GetRun implements store.Store.
func (st *Store) GetRun(ctx context.Context, sessionID, runID string) (*store.Run, error) {
	r, err := scanRun(st.pool.QueryRow(ctx, `SELECT `+runColumns+` FROM runs WHERE session_id = $1 AND run_id = $2`, sessionID, runID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, store.ErrNotFound
	}
	return r, err
}

// ListRuns implements store.Store.
func (st *Store) ListRuns(ctx context.Context, sessionID string, p store.Page) ([]*store.Run, string, error) {
	after, err := store.DecodeOrdinalCursor(p.Cursor)
	if err != nil {
		return nil, "", err
	}
	if err := st.exists(ctx, sessionID); err != nil {
		return nil, "", err
	}
	limit := 0
	if p.Limit > 0 {
		limit = p.Limit + 1
	}
	rows, err := st.pool.Query(ctx, `SELECT `+runColumns+` FROM runs WHERE session_id = $1 AND ordinal > $2 ORDER BY ordinal LIMIT $3`, sessionID, after, nullableLimit(limit))
	if err != nil {
		return nil, "", err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*store.Run, error) { return scanRun(row) })
	if err != nil {
		return nil, "", err
	}
	next := ""
	if p.Limit > 0 && len(items) > p.Limit {
		items = items[:p.Limit]
		next = store.EncodeOrdinalCursor(items[len(items)-1].Ordinal)
	}
	return items, next, nil
}

// ListMessages implements store.Store.
func (st *Store) ListMessages(ctx context.Context, sessionID string, beforeSeq int64) ([]agui.Message, error) {
	if err := st.exists(ctx, sessionID); err != nil {
		return nil, err
	}
	all, err := queryMessages(ctx, st.pool, sessionID)
	if err != nil {
		return nil, err
	}
	var out []agui.Message
	for _, m := range all {
		if beforeSeq == 0 || m.Seq < beforeSeq {
			out = append(out, m.Message)
		}
	}
	return out, nil
}

// ReadEvents implements store.Store.
func (st *Store) ReadEvents(ctx context.Context, sessionID string, afterSeq int64, limit int) ([]store.Event, error) {
	rows, err := st.pool.Query(ctx, `SELECT seq, run_id, type, payload FROM session_events WHERE session_id = $1 AND seq > $2 ORDER BY seq LIMIT $3`,
		sessionID, afterSeq, nullableLimit(limit))
	if err != nil {
		return nil, err
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (store.Event, error) {
		ev := store.Event{SessionID: sessionID}
		var typ string
		var payload []byte
		err := row.Scan(&ev.Seq, &ev.RunID, &typ, &payload)
		ev.Type, ev.Payload = agui.EventType(typ), payload
		return ev, err
	})
	if err != nil {
		return nil, err
	}
	if len(events) == 0 {
		// Only an empty read needs to tell "nothing new" from "no session".
		if err := st.exists(ctx, sessionID); err != nil {
			return nil, err
		}
	}
	return events, nil
}

// ListInterrupts implements store.Store.
func (st *Store) ListInterrupts(ctx context.Context, sessionID string, p store.Page) (items []*store.Interrupt, fleetSeq int64, next string, err error) {
	after, afterID, has, err := store.DecodeTimeCursor(p.Cursor)
	if err != nil {
		return nil, 0, "", err
	}
	where, args := "status = 'pending'", []any{}
	if sessionID != "" {
		args = append(args, sessionID)
		where += " AND session_id = $1"
	}
	if has {
		args = append(args, after, afterID)
		where += fmt.Sprintf(" AND (created_at, interrupt_id) < ($%d, $%d)", len(args)-1, len(args))
	}
	limit := ""
	if p.Limit > 0 {
		limit = fmt.Sprintf(" LIMIT %d", p.Limit+1)
	}
	err = st.snapshot(ctx, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT head_seq FROM fleet_counter`).Scan(&fleetSeq); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT `+interruptColumns+` FROM interrupts WHERE `+where+` ORDER BY created_at DESC, interrupt_id DESC`+limit, args...)
		if err != nil {
			return err
		}
		items, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (*store.Interrupt, error) { return scanInterrupt(row) })
		return err
	})
	if err != nil {
		return nil, 0, "", err
	}
	if p.Limit > 0 && len(items) > p.Limit {
		items = items[:p.Limit]
		last := items[len(items)-1]
		next = store.EncodeTimeCursor(last.CreatedAt, last.ID)
	}
	return items, fleetSeq, next, nil
}

// ListViews implements store.Store.
func (st *Store) ListViews(ctx context.Context, sessionID string) ([]*store.View, error) {
	if err := st.exists(ctx, sessionID); err != nil {
		return nil, err
	}
	rows, err := st.pool.Query(ctx, `SELECT `+viewColumns+` FROM views WHERE session_id = $1 ORDER BY created_at, view_id`, sessionID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*store.View, error) { return scanView(row) })
}

// GetArtifact implements store.Store.
func (st *Store) GetArtifact(ctx context.Context, sessionID, artifactID string) (*store.Artifact, error) {
	a, err := scanArtifact(st.pool.QueryRow(ctx, `SELECT `+artifactColumns+` FROM artifacts WHERE session_id = $1 AND artifact_id = $2`, sessionID, artifactID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, store.ErrNotFound
	}
	return a, err
}

// ListArtifacts implements store.Store.
func (st *Store) ListArtifacts(ctx context.Context, sessionID string, p store.Page) ([]*store.Artifact, string, error) {
	after, afterID, has, err := store.DecodeTimeCursor(p.Cursor)
	if err != nil {
		return nil, "", err
	}
	if err := st.exists(ctx, sessionID); err != nil {
		return nil, "", err
	}
	where, args := "session_id = $1 AND status = 'ready'", []any{sessionID}
	if has {
		args = append(args, after, afterID)
		where += " AND (created_at, artifact_id) < ($2, $3)"
	}
	limit := ""
	if p.Limit > 0 {
		limit = fmt.Sprintf(" LIMIT %d", p.Limit+1)
	}
	rows, err := st.pool.Query(ctx, `SELECT `+artifactColumns+` FROM artifacts WHERE `+where+` ORDER BY created_at DESC, artifact_id DESC`+limit, args...)
	if err != nil {
		return nil, "", err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*store.Artifact, error) { return scanArtifact(row) })
	if err != nil {
		return nil, "", err
	}
	next := ""
	if p.Limit > 0 && len(items) > p.Limit {
		items = items[:p.Limit]
		last := items[len(items)-1]
		next = store.EncodeTimeCursor(last.CreatedAt, last.ID)
	}
	return items, next, nil
}

// ReadFleetEvents implements store.Store.
func (st *Store) ReadFleetEvents(ctx context.Context, afterSeq int64, limit int) ([]store.FleetEvent, error) {
	rows, err := st.pool.Query(ctx, `SELECT seq, type, session_id, payload FROM fleet_events WHERE seq > $1 ORDER BY seq LIMIT $2`, afterSeq, nullableLimit(limit))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (store.FleetEvent, error) {
		var ev store.FleetEvent
		var payload []byte
		err := row.Scan(&ev.Seq, &ev.Type, &ev.SessionID, &payload)
		ev.Payload = payload
		return ev, err
	})
}

// FleetWatermark implements store.Store.
func (st *Store) FleetWatermark(ctx context.Context) (head, prunedThrough int64, err error) {
	err = st.pool.QueryRow(ctx, `SELECT head_seq, pruned_through_seq FROM fleet_counter`).Scan(&head, &prunedThrough)
	return head, prunedThrough, err
}

// GetHarness implements store.Store.
func (st *Store) GetHarness(ctx context.Context, name string) (*store.HarnessRecord, error) {
	h, err := scanHarness(st.pool.QueryRow(ctx, `SELECT `+harnessColumns+` FROM harness_catalog WHERE harness = $1`, name))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, store.ErrNotFound
	}
	return h, err
}

// ListHarnesses implements store.Store.
func (st *Store) ListHarnesses(ctx context.Context) ([]*store.HarnessRecord, error) {
	rows, err := st.pool.Query(ctx, `SELECT `+harnessColumns+` FROM harness_catalog ORDER BY harness ASC`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*store.HarnessRecord, error) { return scanHarness(row) })
}

// PutHarness implements store.Store.
func (st *Store) PutHarness(ctx context.Context, h *store.HarnessRecord) error {
	authMethods := h.AuthMethods
	if authMethods == nil {
		authMethods = []api.HarnessAuthMethod{}
	}
	models := h.Models
	if models == nil {
		models = []api.HarnessModel{}
	}
	_, err := st.pool.Exec(ctx, `
		INSERT INTO harness_catalog (`+harnessColumns+`, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,clock_timestamp())
		ON CONFLICT (harness) DO UPDATE SET
			display_name = EXCLUDED.display_name,
			status = EXCLUDED.status,
			auth_methods = EXCLUDED.auth_methods,
			default_model = EXCLUDED.default_model,
			models = EXCLUDED.models,
			models_refreshed_at = EXCLUDED.models_refreshed_at,
			error_message = EXCLUDED.error_message,
			updated_at = clock_timestamp()`,
		h.Harness, h.DisplayName, string(h.Status), jsonOrNull(authMethods), h.DefaultModel, jsonOrNull(models), h.ModelsRefreshedAt, h.ErrorMessage)
	return err
}

// DeleteHarness implements store.Store.
func (st *Store) DeleteHarness(ctx context.Context, name string) error {
	tag, err := st.pool.Exec(ctx, `DELETE FROM harness_catalog WHERE harness = $1`, name)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return store.ErrNotFound
	}
	return nil
}
