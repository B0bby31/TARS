package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/b0bby31/tars/internal/ids"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// Live view kinds.
const (
	ViewVNC      = "vnc"
	ViewTerminal = "terminal_pty"
)

// ProfileViews returns the live views a profile declares, in
// capabilities.custom.liveViews.
func ProfileViews(p api.Profile) []string {
	list, _ := p.Capabilities.Custom["liveViews"].([]any)
	var out []string
	for _, v := range list {
		if kind, ok := v.(string); ok && !slices.Contains(out, kind) {
			out = append(out, kind)
		}
	}
	// A profile built in this process has the list as it was written.
	typed, _ := p.Capabilities.Custom["liveViews"].([]string)
	for _, kind := range typed {
		if !slices.Contains(out, kind) {
			out = append(out, kind)
		}
	}
	return out
}

// viewKinds are the views the session has while it has a sandbox: those its
// profile declares, of the kinds this deployment can stream.
func (t *txn) viewKinds() []string {
	var profile api.Profile
	if json.Unmarshal(t.s.ProfileSnapshot, &profile) != nil {
		return nil
	}
	var out []string
	for _, kind := range ProfileViews(profile) {
		if slices.Contains(t.e.cfg.Capabilities.LiveViews, kind) {
			out = append(out, kind)
		}
	}
	return out
}

func (t *txn) fleetView(v *store.View) {
	ev := api.ViewUpdatedEvent{
		Type: api.FleetViewUpdated, SessionID: t.s.ID, Timestamp: rfc3339(t.now),
		ViewID: v.ID, Kind: v.Kind, Status: v.Status,
	}
	t.tx.AppendFleet(api.FleetViewUpdated, func(seq int64) json.RawMessage {
		ev.Seq = seq
		raw, _ := json.Marshal(ev)
		return raw
	})
}

// openViews makes the session's views active: its sandbox is there. A view
// keeps its id across the sandboxes a session has had.
func (t *txn) openViews() error {
	kinds := t.viewKinds()
	if len(kinds) == 0 {
		return nil
	}
	have, err := t.tx.Views()
	if err != nil {
		return err
	}
	for _, kind := range kinds {
		var v *store.View
		for _, h := range have {
			if h.Kind == kind {
				v = h
			}
		}
		switch {
		case v == nil:
			v = &store.View{ID: ids.New("vw"), SessionID: t.s.ID, Kind: kind, CreatedAt: t.now}
		case v.Status == store.ViewActive:
			continue
		}
		v.Status, v.Announced = store.ViewActive, false
		t.tx.PutView(v)
		t.fleetView(v)
	}
	return nil
}

// closeViews ends the session's views: its sandbox is going.
func (t *txn) closeViews() error {
	have, err := t.tx.Views()
	if err != nil {
		return err
	}
	for _, v := range have {
		if v.Status == store.ViewActive {
			v.Status = store.ViewClosed
			t.tx.PutView(v)
			t.fleetView(v)
		}
	}
	return nil
}

// announceViews shows a run's readers the views that became active since
// the last run. The event carries no credential.
func (t *txn) announceViews(runID string) error {
	if len(t.e.cfg.Capabilities.LiveViews) == 0 {
		return nil
	}
	have, err := t.tx.Views()
	if err != nil {
		return err
	}
	for _, v := range have {
		if v.Status != store.ViewActive || v.Announced {
			continue
		}
		t.emit(runID, agui.EventTypeActivitySnapshot, agui.ActivitySnapshotEvent{
			Timestamp: msOf(t.now), MessageID: v.ID, ActivityType: "live_view",
			Content: map[string]any{"viewId": v.ID, "kind": v.Kind, "status": v.Status},
		})
		v.Announced = true
		t.tx.PutView(v)
	}
	return nil
}

// ViewOf returns an active view of a session for someone who wants to
// watch it.
func (e *Engine) ViewOf(ctx context.Context, sessionID, viewID string) (*store.Session, *store.View, error) {
	s, err := e.store.GetSession(ctx, sessionID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil, NotFound("session", sessionID)
	}
	if err != nil {
		return nil, nil, err
	}
	views, err := e.store.ListViews(ctx, sessionID)
	if err != nil {
		return nil, nil, err
	}
	for _, v := range views {
		if v.ID != viewID {
			continue
		}
		if v.Status != store.ViewActive {
			return nil, nil, conflict(api.CodeSessionClosed, "Session %q is %s: view %q has ended.", sessionID, s.Status, viewID)
		}
		return s, v, nil
	}
	return nil, nil, NotFound("view", viewID)
}

// terminalCols and terminalRows are the size of the terminal Hands shows,
// which is fixed (internal/hands: NewTerminal).
const terminalCols, terminalRows = 120, 40

// LiveViewOf is a view as the API shows it. Its metadata is what is known
// of it here: a terminal's size, which is fixed. A desktop's is set in its
// sandbox and not reported, so it is left out.
func LiveViewOf(v *store.View) api.LiveView {
	metadata := v.Metadata
	if metadata == nil && v.Kind == ViewTerminal {
		metadata = map[string]any{"cols": terminalCols, "rows": terminalRows}
	}
	return api.LiveView{ViewID: v.ID, SessionID: v.SessionID, Kind: v.Kind, Interactive: false, Status: v.Status, Metadata: metadata}
}
