package engine

import (
	"time"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/api"
)

func timePtr(t *time.Time) *string {
	if t == nil {
		return nil
	}
	s := rfc3339(*t)
	return &s
}

// SessionView is the API form of a session.
func SessionView(s *store.Session) api.Session {
	return api.Session{
		SessionID: s.ID, ParentSessionID: strPtr(s.ParentID), Depth: int64(s.Depth), Profile: s.Profile, Harness: s.Harness, Model: strPtr(s.Model), Status: s.Status,
		Workspace: s.Workspace, Lifecycle: s.Lifecycle, ActiveRunID: strPtr(s.ActiveRunID), LatestRunID: strPtr(s.LatestRunID),
		PendingInterruptCount: int64(s.PendingInterruptCount), Usage: s.Usage, CreatedBy: s.CreatedBy,
		CreatedAt: rfc3339(s.CreatedAt), StartedAt: timePtr(s.StartedAt), LastActivityAt: timePtr(s.LastActivityAt),
		ExpiresAt: timePtr(s.ExpiresAt), ClosedAt: timePtr(s.ClosedAt), ErrorMessage: strPtr(s.ErrorMessage), Runtime: s.Runtime,
	}
}

// RunView is the API form of a run.
func RunView(r *store.Run) api.Run {
	var startSeq *int64
	if r.StartSeq > 0 {
		startSeq = &r.StartSeq
	}
	return api.Run{
		RunID: r.ID, SessionID: r.SessionID, ParentRunID: strPtr(r.ParentRunID), Status: r.Status, StartSeq: startSeq,
		Outcome: r.Outcome, Result: r.Result, Usage: r.Usage, Error: r.Error,
		CreatedAt: rfc3339(r.CreatedAt), StartedAt: timePtr(r.StartedAt), FinishedAt: timePtr(r.FinishedAt),
	}
}
