package store

import (
	"encoding/base64"
	"encoding/json"
	"time"

	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

func cloneTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	c := *t
	return &c
}

func cloneJSON[T any](v T) T {
	raw, err := json.Marshal(v)
	if err != nil {
		panic("store: clone: " + err.Error())
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		panic("store: clone: " + err.Error())
	}
	return out
}

// Clone returns a deep copy.
func (s *Session) Clone() *Session {
	if s == nil {
		return nil
	}
	c := *s
	if s.Workspace != nil {
		w := *s.Workspace
		c.Workspace = &w
	}
	c.Usage = append([]agui.TokenUsage(nil), s.Usage...)
	for i := range c.Usage {
		c.Usage[i] = cloneJSON(c.Usage[i])
	}
	c.StartedAt = cloneTime(s.StartedAt)
	c.LastActivityAt = cloneTime(s.LastActivityAt)
	c.ExpiresAt = cloneTime(s.ExpiresAt)
	c.ClosedAt = cloneTime(s.ClosedAt)
	c.IdleSince = cloneTime(s.IdleSince)
	c.QueuedAt = cloneTime(s.QueuedAt)
	c.StartingAt = cloneTime(s.StartingAt)
	c.NextDeadlineAt = cloneTime(s.NextDeadlineAt)
	c.LinkLostAt = cloneTime(s.LinkLostAt)
	if s.Runtime != nil {
		c.Runtime = cloneJSON(s.Runtime)
	}
	return &c
}

// Clone returns a deep copy.
func (r *Run) Clone() *Run {
	if r == nil {
		return nil
	}
	c := *r
	if r.Outcome != nil {
		o := cloneJSON(*r.Outcome)
		c.Outcome = &o
	}
	if r.Error != nil {
		e := *r.Error
		c.Error = &e
	}
	c.Usage = append([]agui.TokenUsage(nil), r.Usage...)
	for i := range c.Usage {
		c.Usage[i] = cloneJSON(c.Usage[i])
	}
	c.StartedAt = cloneTime(r.StartedAt)
	c.FinishedAt = cloneTime(r.FinishedAt)
	c.DeadlineAt = cloneTime(r.DeadlineAt)
	c.CancelRequestedAt = cloneTime(r.CancelRequestedAt)
	return &c
}

// Clone returns a deep copy.
// Clone returns a copy.
func (v *View) Clone() *View {
	if v == nil {
		return nil
	}
	c := *v
	if v.Metadata != nil {
		c.Metadata = make(map[string]any, len(v.Metadata))
		for k, val := range v.Metadata {
			c.Metadata[k] = val
		}
	}
	return &c
}

// Clone returns a copy.
func (a *Artifact) Clone() *Artifact {
	if a == nil {
		return nil
	}
	c := *a
	return &c
}

// Clone returns a deep copy.
func (h *HarnessRecord) Clone() *HarnessRecord {
	if h == nil {
		return nil
	}
	c := *h
	if h.AuthMethods != nil {
		c.AuthMethods = append([]api.HarnessAuthMethod(nil), h.AuthMethods...)
	}
	if h.Models != nil {
		c.Models = append([]api.HarnessModel(nil), h.Models...)
	}
	c.ModelsRefreshedAt = cloneTime(h.ModelsRefreshedAt)
	return &c
}

func (i *Interrupt) Clone() *Interrupt {
	if i == nil {
		return nil
	}
	c := *i
	c.Interrupt = cloneJSON(i.Interrupt)
	c.ExpiresAt = cloneTime(i.ExpiresAt)
	c.ResolvedAt = cloneTime(i.ResolvedAt)
	return &c
}

// CloneMessage returns a deep copy.
func CloneMessage(m Message) Message {
	m.Message = cloneJSON(m.Message)
	return m
}

// HoldsCompute reports whether a session in this status occupies a sandbox.
func HoldsCompute(status api.SessionStatus) bool {
	switch status {
	case api.SessionStatusStarting, api.SessionStatusRunning, api.SessionStatusIdle, api.SessionStatusAwaitingInterrupt:
		return true
	}
	return false
}

// Cursors are opaque to clients: base64url JSON.

func encodeCursor(v any) string {
	raw, _ := json.Marshal(v)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeCursor(cursor string, v any) error {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return ErrInvalidCursor
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return ErrInvalidCursor
	}
	return nil
}

// timeCursor pages lists ordered by creation time, newest first.
type timeCursor struct {
	T  int64  `json:"t"`
	ID string `json:"id"`
}

type ordinalCursor struct {
	N int64 `json:"n"`
}

// Decoding wants every field present: a cursor such as "{}" was not made
// here, and must not read as the zero position.
type timeCursorIn struct {
	T  *int64  `json:"t"`
	ID *string `json:"id"`
}

type ordinalCursorIn struct {
	N *int64 `json:"n"`
}

// MatchSession reports whether s passes the filter.
func MatchSession(s *Session, f SessionFilter) bool {
	if len(f.Statuses) > 0 {
		ok := false
		for _, st := range f.Statuses {
			ok = ok || s.Status == st
		}
		if !ok {
			return false
		}
	}
	if f.Profile != "" && s.Profile != f.Profile {
		return false
	}
	if f.ParentID != "" && s.ParentID != f.ParentID {
		return false
	}
	if f.Depth != nil && s.Depth != *f.Depth {
		return false
	}
	if f.WorkspaceID != "" && (s.Workspace == nil || s.Workspace.WorkspaceID != f.WorkspaceID) {
		return false
	}
	return true
}

// NewerSession orders sessions newest first, by ID on a tie.
func NewerSession(a, b *Session) bool {
	if !a.CreatedAt.Equal(b.CreatedAt) {
		return a.CreatedAt.After(b.CreatedAt)
	}
	return a.ID > b.ID
}

// EncodeTimeCursor makes the cursor that continues after an item.
func EncodeTimeCursor(t time.Time, id string) string {
	return encodeCursor(timeCursor{T: t.UnixNano(), ID: id})
}

// DecodeTimeCursor reads a cursor made by EncodeTimeCursor. ok is false for
// an empty cursor.
func DecodeTimeCursor(cursor string) (t time.Time, id string, ok bool, err error) {
	if cursor == "" {
		return time.Time{}, "", false, nil
	}
	var c timeCursorIn
	if err := decodeCursor(cursor, &c); err != nil || c.T == nil || c.ID == nil || *c.ID == "" {
		return time.Time{}, "", false, ErrInvalidCursor
	}
	return time.Unix(0, *c.T).UTC(), *c.ID, true, nil
}

// PageByTime cuts one page out of items already sorted newest first.
func PageByTime[T any](items []T, p Page, key func(T) (time.Time, string)) ([]T, string, error) {
	after, afterID, has, err := DecodeTimeCursor(p.Cursor)
	if err != nil {
		return nil, "", err
	}
	start := 0
	if has {
		start = len(items)
		for i, item := range items {
			t, id := key(item)
			if t.Before(after) || (t.Equal(after) && id < afterID) {
				start = i
				break
			}
		}
	}
	items = items[start:]
	if p.Limit > 0 && len(items) > p.Limit {
		items = items[:p.Limit]
		t, id := key(items[len(items)-1])
		return items, EncodeTimeCursor(t, id), nil
	}
	return items, "", nil
}

// EncodeOrdinalCursor makes the cursor that continues after ordinal n.
func EncodeOrdinalCursor(n int64) string { return encodeCursor(ordinalCursor{N: n}) }

// DecodeOrdinalCursor reads a cursor made by EncodeOrdinalCursor; an empty
// cursor is 0.
func DecodeOrdinalCursor(cursor string) (int64, error) {
	if cursor == "" {
		return 0, nil
	}
	var c ordinalCursorIn
	if err := decodeCursor(cursor, &c); err != nil || c.N == nil || *c.N < 0 {
		return 0, ErrInvalidCursor
	}
	return *c.N, nil
}
