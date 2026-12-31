package postgres

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// querier is what both a pool and a transaction can do.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// jsonOrNull encodes a value for a JSON column; nil pointers, nil maps and
// empty slices become NULL.
func jsonOrNull(v any) any {
	switch x := v.(type) {
	case *agui.RunFinishedOutcome:
		if x == nil {
			return nil
		}
	case *api.RunError:
		if x == nil {
			return nil
		}
	case *api.SessionWorkspace:
		if x == nil {
			return nil
		}
	case []agui.TokenUsage:
		if len(x) == 0 {
			return nil
		}
	case map[string]any:
		if x == nil {
			return nil
		}
	}
	raw, err := json.Marshal(v)
	if err != nil {
		panic("postgres: " + err.Error())
	}
	return string(raw)
}

// rawOrNull passes JSON through; empty becomes NULL.
func rawOrNull(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	return string(raw)
}

func textArray(v []string) []string {
	if v == nil {
		return []string{}
	}
	return v
}

func decode[T any](raw []byte, dst *T) error {
	if len(raw) == 0 {
		return nil
	}
	return json.Unmarshal(raw, dst)
}

func utc(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

const sessionColumns = `session_id, parent_session_id, depth, profile, harness, model, status, workspace, lifecycle, active_run_id, latest_run_id,
	pending_interrupt_count, usage, created_by, created_at, started_at, last_activity_at, expires_at, closed_at, error_message,
	runtime, profile_snapshot, next_seq, pruned_through_seq, attach_generation, last_applied_relay_seq, translator_state,
	acp_session_id, last_completed_run_id, last_terminal_seq, idle_since, queued_at, starting_at, next_deadline_at, run_ordinal, control_token_hash, link_lost_at`

func scanSession(row pgx.Row) (*store.Session, error) {
	var s store.Session
	var status string
	var workspace, lifecycle, usage, runtime, snapshot, translator []byte
	err := row.Scan(&s.ID, &s.ParentID, &s.Depth, &s.Profile, &s.Harness, &s.Model, &status, &workspace, &lifecycle, &s.ActiveRunID, &s.LatestRunID,
		&s.PendingInterruptCount, &usage, &s.CreatedBy, &s.CreatedAt, &s.StartedAt, &s.LastActivityAt, &s.ExpiresAt, &s.ClosedAt, &s.ErrorMessage,
		&runtime, &snapshot, &s.NextSeq, &s.PrunedThroughSeq, &s.AttachGeneration, &s.LastAppliedRelaySeq, &translator,
		&s.AgentSessionID, &s.LastCompletedRunID, &s.LastTerminalSeq, &s.IdleSince, &s.QueuedAt, &s.StartingAt, &s.NextDeadlineAt, &s.RunOrdinal, &s.ControlTokenHash, &s.LinkLostAt)
	if err != nil {
		return nil, err
	}
	s.Status = api.SessionStatus(status)
	s.ProfileSnapshot, s.TranslatorState = snapshot, translator
	s.CreatedAt = s.CreatedAt.UTC()
	for _, t := range []**time.Time{&s.StartedAt, &s.LastActivityAt, &s.ExpiresAt, &s.ClosedAt, &s.IdleSince, &s.QueuedAt, &s.StartingAt, &s.NextDeadlineAt, &s.LinkLostAt} {
		*t = utc(*t)
	}
	if len(workspace) > 0 {
		s.Workspace = &api.SessionWorkspace{}
		if err := json.Unmarshal(workspace, s.Workspace); err != nil {
			return nil, err
		}
	}
	if err := decode(lifecycle, &s.Lifecycle); err != nil {
		return nil, err
	}
	if err := decode(usage, &s.Usage); err != nil {
		return nil, err
	}
	if err := decode(runtime, &s.Runtime); err != nil {
		return nil, err
	}
	return &s, nil
}

func (t *sessionTx) writeSession(s *store.Session) error {
	_, err := t.tx.Exec(t.ctx, `
		INSERT INTO sessions (`+sessionColumns+`)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34,$35,$36,$37)
		ON CONFLICT (session_id) DO UPDATE SET
			parent_session_id = EXCLUDED.parent_session_id, depth = EXCLUDED.depth, profile = EXCLUDED.profile,
			harness = EXCLUDED.harness, model = EXCLUDED.model, status = EXCLUDED.status,
			workspace = EXCLUDED.workspace, lifecycle = EXCLUDED.lifecycle, active_run_id = EXCLUDED.active_run_id,
			latest_run_id = EXCLUDED.latest_run_id, pending_interrupt_count = EXCLUDED.pending_interrupt_count, usage = EXCLUDED.usage,
			created_by = EXCLUDED.created_by, started_at = EXCLUDED.started_at, last_activity_at = EXCLUDED.last_activity_at,
			expires_at = EXCLUDED.expires_at, closed_at = EXCLUDED.closed_at, error_message = EXCLUDED.error_message,
			runtime = EXCLUDED.runtime, profile_snapshot = EXCLUDED.profile_snapshot, next_seq = EXCLUDED.next_seq,
			pruned_through_seq = EXCLUDED.pruned_through_seq, attach_generation = EXCLUDED.attach_generation,
			last_applied_relay_seq = EXCLUDED.last_applied_relay_seq, translator_state = EXCLUDED.translator_state,
			acp_session_id = EXCLUDED.acp_session_id, last_completed_run_id = EXCLUDED.last_completed_run_id,
			last_terminal_seq = EXCLUDED.last_terminal_seq, idle_since = EXCLUDED.idle_since, queued_at = EXCLUDED.queued_at,
			starting_at = EXCLUDED.starting_at, next_deadline_at = EXCLUDED.next_deadline_at, run_ordinal = EXCLUDED.run_ordinal,
			control_token_hash = EXCLUDED.control_token_hash, link_lost_at = EXCLUDED.link_lost_at`,
		s.ID, s.ParentID, s.Depth, s.Profile, s.Harness, s.Model, string(s.Status), jsonOrNull(s.Workspace), jsonOrNull(s.Lifecycle), s.ActiveRunID, s.LatestRunID,
		s.PendingInterruptCount, jsonOrNull(s.Usage), s.CreatedBy, s.CreatedAt, s.StartedAt, s.LastActivityAt, s.ExpiresAt, s.ClosedAt, s.ErrorMessage,
		jsonOrNull(s.Runtime), rawOrNull(s.ProfileSnapshot), s.NextSeq, s.PrunedThroughSeq, s.AttachGeneration, s.LastAppliedRelaySeq, rawOrNull(s.TranslatorState),
		s.AgentSessionID, s.LastCompletedRunID, s.LastTerminalSeq, s.IdleSince, s.QueuedAt, s.StartingAt, s.NextDeadlineAt, s.RunOrdinal, s.ControlTokenHash, s.LinkLostAt)
	return err
}

const runColumns = `session_id, run_id, ordinal, parent_run_id, status, start_seq, outcome, result, usage, error, created_at,
	started_at, finished_at, request_hash, input, deadline_at, cancel_requested_at`

func scanRun(row pgx.Row) (*store.Run, error) {
	var r store.Run
	var status string
	var outcome, result, usage, runErr, input []byte
	err := row.Scan(&r.SessionID, &r.ID, &r.Ordinal, &r.ParentRunID, &status, &r.StartSeq, &outcome, &result, &usage, &runErr, &r.CreatedAt,
		&r.StartedAt, &r.FinishedAt, &r.RequestHash, &input, &r.DeadlineAt, &r.CancelRequestedAt)
	if err != nil {
		return nil, err
	}
	r.Status, r.Result, r.Input, r.CreatedAt = api.RunStatus(status), result, input, r.CreatedAt.UTC()
	for _, t := range []**time.Time{&r.StartedAt, &r.FinishedAt, &r.DeadlineAt, &r.CancelRequestedAt} {
		*t = utc(*t)
	}
	if len(outcome) > 0 {
		r.Outcome = &agui.RunFinishedOutcome{}
		if err := json.Unmarshal(outcome, r.Outcome); err != nil {
			return nil, err
		}
	}
	if len(runErr) > 0 {
		r.Error = &api.RunError{}
		if err := json.Unmarshal(runErr, r.Error); err != nil {
			return nil, err
		}
	}
	return &r, decode(usage, &r.Usage)
}

const viewColumns = `session_id, view_id, kind, status, metadata, announced, created_at`

func scanView(row pgx.Row) (*store.View, error) {
	var v store.View
	var metadata []byte
	if err := row.Scan(&v.SessionID, &v.ID, &v.Kind, &v.Status, &metadata, &v.Announced, &v.CreatedAt); err != nil {
		return nil, err
	}
	if len(metadata) > 0 {
		if err := json.Unmarshal(metadata, &v.Metadata); err != nil {
			return nil, err
		}
	}
	v.CreatedAt = v.CreatedAt.UTC()
	return &v, nil
}

const harnessColumns = `harness, display_name, status, auth_methods, default_model, models, models_refreshed_at, error_message`

func scanHarness(row pgx.Row) (*store.HarnessRecord, error) {
	var h store.HarnessRecord
	var status string
	var authMethods, models []byte
	if err := row.Scan(&h.Harness, &h.DisplayName, &status, &authMethods, &h.DefaultModel, &models, &h.ModelsRefreshedAt, &h.ErrorMessage); err != nil {
		return nil, err
	}
	h.Status = api.HarnessAuthStatus(status)
	h.ModelsRefreshedAt = utc(h.ModelsRefreshedAt)
	if err := decode(authMethods, &h.AuthMethods); err != nil {
		return nil, err
	}
	if err := decode(models, &h.Models); err != nil {
		return nil, err
	}
	return &h, nil
}

const artifactColumns = `session_id, artifact_id, run_id, name, mime_type, size_bytes, sha256, status, created_at`

func scanArtifact(row pgx.Row) (*store.Artifact, error) {
	var a store.Artifact
	if err := row.Scan(&a.SessionID, &a.ID, &a.RunID, &a.Name, &a.MimeType, &a.SizeBytes, &a.SHA256, &a.Status, &a.CreatedAt); err != nil {
		return nil, err
	}
	a.CreatedAt = a.CreatedAt.UTC()
	return &a, nil
}

const interruptColumns = `session_id, interrupt_id, run_id, interrupt, agent_request_id, options, status, created_at, expires_at,
	resolved_at, resolved_by_run, resolved_by`

func scanInterrupt(row pgx.Row) (*store.Interrupt, error) {
	var i store.Interrupt
	var interrupt, options []byte
	err := row.Scan(&i.SessionID, &i.ID, &i.RunID, &interrupt, &i.AgentRequestID, &options, &i.Status, &i.CreatedAt, &i.ExpiresAt,
		&i.ResolvedAt, &i.ResolvedByRun, &i.ResolvedBy)
	if err != nil {
		return nil, err
	}
	i.Options, i.CreatedAt, i.ExpiresAt, i.ResolvedAt = options, i.CreatedAt.UTC(), utc(i.ExpiresAt), utc(i.ResolvedAt)
	return &i, decode(interrupt, &i.Interrupt)
}

func queryMessages(ctx context.Context, q querier, sessionID string) ([]store.Message, error) {
	rows, err := q.Query(ctx, `SELECT seq, run_id, message FROM session_messages WHERE session_id = $1 ORDER BY position`, sessionID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (store.Message, error) {
		var m store.Message
		var raw []byte
		if err := row.Scan(&m.Seq, &m.RunID, &raw); err != nil {
			return m, err
		}
		return m, json.Unmarshal(raw, &m.Message)
	})
}
