package httpapi

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/stream"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

func (s *Server) getCapabilities(w http.ResponseWriter, _ *http.Request) error {
	caps := s.Engine.Capabilities()
	views := caps.LiveViews
	if views == nil {
		views = []string{}
	}
	writeJSON(w, http.StatusOK, api.CapabilitiesResponse{
		Backend: s.Backend, Version: s.Version, EventProtocol: "ag-ui/" + agui.ProtocolVersion,
		Capabilities: api.CapabilitiesResponseCapabilities{
			Sessions: true, SessionTrees: caps.SessionTrees, Hibernation: caps.Hibernation, Interrupts: caps.Interrupts,
			Workspaces: caps.Workspaces, Artifacts: caps.Artifacts, Harnesses: caps.Harnesses, HistoryEditing: false, LiveViews: views,
		},
	})
	return nil
}

func (s *Server) listProfiles(w http.ResponseWriter, r *http.Request) error {
	p, err := page(r)
	if err != nil {
		return err
	}
	after := ""
	if p.Cursor != "" {
		raw, err := base64.RawURLEncoding.DecodeString(p.Cursor)
		if err != nil || len(raw) == 0 {
			return store.ErrInvalidCursor
		}
		after = string(raw)
	}
	out := api.ProfileList{Items: []api.Profile{}}
	for _, profile := range s.Engine.Profiles().List() {
		if profile.Name <= after && after != "" {
			continue
		}
		if len(out.Items) == p.Limit {
			out.NextCursor = base64.RawURLEncoding.EncodeToString([]byte(out.Items[len(out.Items)-1].Name))
			break
		}
		out.Items = append(out.Items, profile)
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

func (s *Server) listWorkspaces(w http.ResponseWriter, r *http.Request) error {
	p, err := page(r)
	if err != nil {
		return err
	}
	// The cursor is the position of the last item returned.
	after := -1
	if p.Cursor != "" {
		raw, err := base64.RawURLEncoding.DecodeString(p.Cursor)
		if err != nil {
			return store.ErrInvalidCursor
		}
		if after, err = strconv.Atoi(string(raw)); err != nil || after < 0 {
			return store.ErrInvalidCursor
		}
	}
	all := s.Engine.Workspaces()
	out := api.WorkspaceList{Items: []api.Workspace{}}
	for i := after + 1; i < len(all); i++ {
		if len(out.Items) == p.Limit {
			out.NextCursor = base64.RawURLEncoding.EncodeToString([]byte(strconv.Itoa(i - 1)))
			break
		}
		out.Items = append(out.Items, all[i])
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

var sessionStatuses = map[api.SessionStatus]bool{
	api.SessionStatusQueued: true, api.SessionStatusStarting: true, api.SessionStatusIdle: true, api.SessionStatusRunning: true,
	api.SessionStatusAwaitingInterrupt: true, api.SessionStatusHibernated: true, api.SessionStatusClosed: true, api.SessionStatusError: true,
}

func (s *Server) listSessions(w http.ResponseWriter, r *http.Request) error {
	p, err := page(r)
	if err != nil {
		return err
	}
	q := r.URL.Query()
	f := store.SessionFilter{Profile: q.Get("profile"), ParentID: q.Get("parentSessionId"), WorkspaceID: q.Get("workspaceId")}
	if q.Has("status") {
		for _, raw := range strings.Split(q.Get("status"), ",") {
			status := api.SessionStatus(strings.TrimSpace(raw))
			if !sessionStatuses[status] {
				return invalid("status %q is not a session status", raw)
			}
			f.Statuses = append(f.Statuses, status)
		}
	}
	if q.Has("depth") {
		depth, err := strconv.Atoi(q.Get("depth"))
		if err != nil || depth < 0 {
			return invalid("depth must be a non-negative integer")
		}
		f.Depth = &depth
	}
	items, fleetSeq, next, err := s.store().ListSessions(r.Context(), f, p)
	if err != nil {
		return err
	}
	out := api.SessionList{Items: make([]api.Session, len(items)), FleetSeq: fleetSeq, NextCursor: next}
	for i, item := range items {
		out.Items[i] = engine.SessionView(item)
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

func (s *Server) getTree(w http.ResponseWriter, r *http.Request) error {
	tree, err := s.Engine.Tree(r.Context(), r.PathValue("sessionId"))
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, tree)
	return nil
}

func (s *Server) listInterrupts(w http.ResponseWriter, r *http.Request) error {
	p, err := page(r)
	if err != nil {
		return err
	}
	items, fleetSeq, next, err := s.store().ListInterrupts(r.Context(), r.URL.Query().Get("sessionId"), p)
	if err != nil {
		return err
	}
	out := api.PendingInterruptList{Items: make([]api.PendingInterrupt, len(items)), FleetSeq: fleetSeq, NextCursor: next}
	for i, item := range items {
		out.Items[i] = api.PendingInterrupt{SessionID: item.SessionID, RunID: item.RunID, Interrupt: item.Interrupt}
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

func (s *Server) postSession(w http.ResponseWriter, r *http.Request) error {
	body, err := readBody(w, r)
	if err != nil {
		return err
	}
	req, err := engine.ParseRequest(body)
	if err != nil {
		return err
	}
	sub, err := s.Engine.Submit(r.Context(), s.principal(r), r.Header.Get("Idempotency-Key"), req)
	if err != nil {
		return err
	}
	if accepts(r, "text/event-stream", "application/json") {
		// A replayed run whose events retention has removed has no stream
		// left to attach to, and one opened would never end.
		if pruned := sub.Session.PrunedThroughSeq; sub.Run.FinishedAt != nil && sub.Run.StartSeq <= pruned {
			return cursorExpired(pruned)
		}
		stream.ServeSession(r.Context(), w, s.store(), stream.SessionRequest{
			SessionID: sub.Session.ID, AfterSeq: sub.AfterSeq, RunID: sub.Run.ID,
		}, s.Stream)
		return nil
	}
	writeJSON(w, http.StatusAccepted, api.SessionAndRun{Session: engine.SessionView(sub.Session), Run: engine.RunView(sub.Run)})
	return nil
}

// session loads the addressed session or fails with 404.
func (s *Server) session(r *http.Request) (*store.Session, error) {
	id := r.PathValue("sessionId")
	sess, err := s.store().GetSession(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		return nil, engine.NotFound("session", id)
	}
	return sess, err
}

func (s *Server) getSession(w http.ResponseWriter, r *http.Request) error {
	sess, err := s.session(r)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, engine.SessionView(sess))
	return nil
}

func (s *Server) getMessages(w http.ResponseWriter, r *http.Request) error {
	snapshot, err := s.Engine.Messages(r.Context(), r.PathValue("sessionId"))
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, snapshot)
	return nil
}

func (s *Server) listRuns(w http.ResponseWriter, r *http.Request) error {
	p, err := page(r)
	if err != nil {
		return err
	}
	if _, err := s.session(r); err != nil {
		return err
	}
	items, next, err := s.store().ListRuns(r.Context(), r.PathValue("sessionId"), p)
	if err != nil {
		return err
	}
	out := api.RunList{Items: make([]api.Run, len(items)), NextCursor: next}
	for i, item := range items {
		out.Items[i] = engine.RunView(item)
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

func (s *Server) getRun(w http.ResponseWriter, r *http.Request) error {
	if _, err := s.session(r); err != nil {
		return err
	}
	run, err := s.store().GetRun(r.Context(), r.PathValue("sessionId"), r.PathValue("runId"))
	if errors.Is(err, store.ErrNotFound) {
		return engine.NotFound("run", r.PathValue("runId"))
	}
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, engine.RunView(run))
	return nil
}

func (s *Server) postCancel(w http.ResponseWriter, r *http.Request) error {
	body, err := readBody(w, r)
	if err != nil {
		return err
	}
	var req api.CancelRequest
	if len(bytes.TrimSpace(body)) > 0 {
		if !json.Valid(body) {
			return engine.Errorf(http.StatusBadRequest, api.CodeInvalidInput, "the request body is not valid JSON")
		}
		var raw map[string]json.RawMessage
		if json.Unmarshal(body, &raw) != nil || raw == nil || json.Unmarshal(body, &req) != nil {
			return invalid("the request body must be an object with an optional string runId")
		}
		if id, ok := raw["runId"]; ok && (req.RunID == "" || string(bytes.TrimSpace(id)) == "null") {
			return invalid("runId must be a non-empty string")
		}
	}
	sess, run, err := s.Engine.Cancel(r.Context(), r.PathValue("sessionId"), req.RunID)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusAccepted, api.SessionAndRun{Session: engine.SessionView(sess), Run: engine.RunView(run)})
	return nil
}

func (s *Server) postClose(w http.ResponseWriter, r *http.Request) error {
	cascade, err := boolParam(r, "cascade", true)
	if err != nil {
		return err
	}
	sess, err := s.Engine.Close(r.Context(), r.PathValue("sessionId"), cascade)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, engine.SessionView(sess))
	return nil
}

func (s *Server) sessionEvents(w http.ResponseWriter, r *http.Request) error {
	after, _, err := cursorParam(r)
	if err != nil {
		return err
	}
	// Only a cold attach is compacted, and only unless the client declines.
	compact, err := boolParam(r, "compact", true)
	if err != nil {
		return err
	}
	sess, err := s.session(r)
	if err != nil {
		return err
	}
	if after > 0 && after < sess.PrunedThroughSeq {
		return cursorExpired(sess.PrunedThroughSeq)
	}
	stream.ServeSession(r.Context(), w, s.store(), stream.SessionRequest{
		SessionID: sess.ID, AfterSeq: after, Compact: compact && after == 0,
	}, s.Stream)
	return nil
}

func (s *Server) fleetEvents(w http.ResponseWriter, r *http.Request) error {
	after, given, err := cursorParam(r)
	if err != nil {
		return err
	}
	head, pruned, err := s.store().FleetWatermark(r.Context())
	if err != nil {
		return err
	}
	switch {
	case !given:
		after = head // live updates only
	case after > 0 && after < pruned:
		return cursorExpired(pruned)
	}
	stream.ServeFleet(r.Context(), w, s.store(), after, s.Stream)
	return nil
}

func (s *Server) getLogs(w http.ResponseWriter, r *http.Request) error {
	follow, err := boolParam(r, "follow", false)
	if err != nil {
		return err
	}
	var tail *int64
	if raw := r.URL.Query().Get("tail"); r.URL.Query().Has("tail") {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 0 {
			return invalid("tail must be a non-negative integer")
		}
		tail = &n
	}
	session, err := s.session(r)
	if err != nil {
		return err
	}
	follow = follow || accepts(r, "text/event-stream", "text/plain")
	// A session without a sandbox has no logs.
	var logs io.ReadCloser = io.NopCloser(strings.NewReader(""))
	if s.Logs != nil {
		if logs, err = s.Logs(r.Context(), session.ID, tail, follow); err != nil {
			return err
		}
	}
	defer logs.Close()
	if follow {
		stream.ServeLines(r.Context(), w, logs, s.Stream)
		return nil
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, logs)
	return nil
}

func (s *Server) listArtifacts(w http.ResponseWriter, r *http.Request) error {
	p, err := page(r)
	if err != nil {
		return err
	}
	items, next, err := s.store().ListArtifacts(r.Context(), r.PathValue("sessionId"), p)
	if errors.Is(err, store.ErrNotFound) {
		return engine.NotFound("session", r.PathValue("sessionId"))
	}
	if err != nil {
		return err
	}
	out := api.ArtifactList{Items: make([]api.Artifact, len(items)), NextCursor: next}
	for i, a := range items {
		out.Items[i] = engine.ArtifactView(a)
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

// getArtifact sends the client to the artifact's bytes in the object store:
// by redirect, or as a URL when the client asks for JSON. The URL is a
// credential, so neither answer may be cached.
func (s *Server) getArtifact(w http.ResponseWriter, r *http.Request) error {
	if _, err := s.session(r); err != nil {
		return err
	}
	id := r.PathValue("artifactId")
	a, err := s.store().GetArtifact(r.Context(), r.PathValue("sessionId"), id)
	if errors.Is(err, store.ErrNotFound) || (err == nil && a.Status != store.ArtifactReady) {
		return engine.NotFound("artifact", id)
	}
	if err != nil {
		return err
	}
	redirect, err := boolParam(r, "redirect", true)
	if err != nil {
		return err
	}
	url, expires, err := s.Download(a)
	if err != nil {
		return err
	}
	w.Header().Set("Cache-Control", "no-store")
	if !redirect || accepts(r, "application/json", "") {
		writeJSON(w, http.StatusOK, api.ArtifactDownload{ArtifactID: a.ID, PresignedURL: url, ExpiresAt: expires.UTC().Format(time.RFC3339)})
		return nil
	}
	w.Header().Set("Location", url)
	w.WriteHeader(http.StatusFound)
	return nil
}

// listViews lists what can be watched now. It carries no credential.
func (s *Server) listViews(w http.ResponseWriter, r *http.Request) error {
	views, err := s.store().ListViews(r.Context(), r.PathValue("sessionId"))
	if errors.Is(err, store.ErrNotFound) {
		return engine.NotFound("session", r.PathValue("sessionId"))
	}
	if err != nil {
		return err
	}
	out := api.LiveViewList{}
	for _, v := range views {
		if v.Status == store.ViewActive {
			out.Items = append(out.Items, engine.LiveViewOf(v))
		}
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

// mintViewToken is the only place a viewer token comes from.
func (s *Server) mintViewToken(w http.ResponseWriter, r *http.Request) error {
	sess, view, err := s.Engine.ViewOf(r.Context(), r.PathValue("sessionId"), r.PathValue("viewId"))
	if err != nil {
		return err
	}
	token, err := s.Mint(r.Context(), sess, view)
	if err != nil {
		return err
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, token)
	return nil
}
