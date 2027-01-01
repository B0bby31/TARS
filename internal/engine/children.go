package engine

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/b0bby31/tars/internal/ids"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// DefaultMaxChildren applies when a profile that may spawn sets no limit.
const DefaultMaxChildren = 5

// MaxDepth is how deep a session tree goes: a child cannot spawn.
const MaxDepth = 1

// ChildInterruptPolicy is implemented by Profiles that can let a parent
// agent answer its children's interrupts. The public Profile has no field
// for it.
type ChildInterruptPolicy interface {
	ResolvesChildInterrupts(profile string) bool
}

// snapshot is a session's profile as stored: the public profile and what
// the public profile has no field for.
type snapshot struct {
	Orchestration          api.ProfileOrchestration `json:"orchestration"`
	ResolveChildInterrupts bool                     `json:"resolveChildInterrupts"`
}

// snapshotOf encodes a profile for a new session.
func (e *Engine) snapshotOf(p api.Profile) (json.RawMessage, error) {
	raw, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	policy, ok := e.profiles.(ChildInterruptPolicy)
	if !ok || !policy.ResolvesChildInterrupts(p.Name) {
		return raw, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	fields["resolveChildInterrupts"] = json.RawMessage("true")
	return json.Marshal(fields)
}

func forbidden(format string, args ...any) *Error {
	return Errorf(http.StatusForbidden, api.CodeForbidden, format, args...)
}

// Caller is a parent session calling the control plane.
type Caller struct {
	SessionID     string
	Orchestration api.ProfileOrchestration
	// ResolveInterrupts says the parent may answer its children's interrupts.
	ResolveInterrupts bool
}

// Principal is how the parent is recorded on what it does.
func (c Caller) Principal() string { return "session:" + c.SessionID }

// maySpawn says whether a session can have children at all.
func maySpawn(s *store.Session) (snapshot, bool) {
	var snap snapshot
	_ = json.Unmarshal(s.ProfileSnapshot, &snap)
	return snap, s.Depth < MaxDepth && snap.Orchestration.AllowSpawn
}

// ControlToken mints the token with which the session's agent calls the
// control plane, replacing any earlier one. Only its hash is stored. A
// session that cannot spawn gets none.
func (e *Engine) ControlToken(ctx context.Context, sessionID string) (string, error) {
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return "", err
	}
	token := base64.RawURLEncoding.EncodeToString([]byte(sessionID)) + "." + base64.RawURLEncoding.EncodeToString(secret)
	issued := false
	err := e.update(ctx, sessionID, func(t *txn) error {
		issued = false
		if t.s == nil {
			return NotFound("session", sessionID)
		}
		if t.s.Status == api.SessionStatusClosed || t.s.Status == api.SessionStatusError {
			// Its token died with it and no other is minted.
			return conflict(api.CodeSessionClosed, "Session %q is %s.", sessionID, t.s.Status)
		}
		if _, ok := maySpawn(t.s); !ok {
			return nil
		}
		t.s.ControlTokenHash = hashToken(token)
		t.touch()
		issued = true
		return nil
	})
	if err != nil || !issued {
		return "", err
	}
	return token, nil
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// errBadToken is what every failed authentication looks like.
var errBadToken = Errorf(http.StatusUnauthorized, api.CodeUnauthenticated, "a valid control-plane token is required")

// Authenticate returns the session a control-plane token belongs to. The
// token is good while the session lives.
func (e *Engine) Authenticate(ctx context.Context, token string) (Caller, error) {
	id, _, ok := strings.Cut(token, ".")
	raw, err := base64.RawURLEncoding.DecodeString(id)
	if !ok || err != nil || len(raw) == 0 {
		return Caller{}, errBadToken
	}
	s, err := e.store.GetSession(ctx, string(raw))
	if errors.Is(err, store.ErrNotFound) {
		return Caller{}, errBadToken
	}
	if err != nil {
		return Caller{}, err
	}
	if s.ControlTokenHash == "" || subtle.ConstantTimeCompare([]byte(s.ControlTokenHash), []byte(hashToken(token))) != 1 {
		return Caller{}, errBadToken
	}
	snap, ok := maySpawn(s)
	if !ok || s.Status == api.SessionStatusClosed || s.Status == api.SessionStatusError {
		return Caller{}, errBadToken
	}
	return Caller{SessionID: s.ID, Orchestration: snap.Orchestration, ResolveInterrupts: snap.ResolveChildInterrupts}, nil
}

// ChildProfiles are the profiles the caller may spawn.
func (e *Engine) ChildProfiles(c Caller) []api.Profile {
	out := []api.Profile{}
	for _, p := range e.profiles.List() {
		if slices.Contains(c.Orchestration.AllowedChildProfiles, p.Name) && !p.Orchestration.AllowSpawn {
			out = append(out, p)
		}
	}
	return out
}

// adopt applies the spawn rules to a session being created by a parent.
// The parent stays locked until the session exists, so its children are
// counted one at a time.
func (t *txn) adopt(parentID string, profile api.Profile) error {
	parent, live, err := t.tx.Parent(parentID)
	if errors.Is(err, store.ErrNotFound) {
		return forbidden("The parent session does not exist.")
	}
	if err != nil {
		return err
	}
	if parent.Status == api.SessionStatusClosed || parent.Status == api.SessionStatusError {
		return conflict(api.CodeSessionClosed, "The parent session is %s.", parent.Status)
	}
	snap, ok := maySpawn(parent)
	switch {
	case parent.Depth >= MaxDepth:
		return forbidden("A child session cannot spawn sessions.")
	case !ok:
		return forbidden("Profile %q does not allow spawning.", parent.Profile)
	case !slices.Contains(snap.Orchestration.AllowedChildProfiles, profile.Name):
		return forbidden("Profile %q may not spawn profile %q.", parent.Profile, profile.Name)
	case profile.Orchestration.AllowSpawn:
		return forbidden("Profile %q spawns sessions itself and cannot be a child.", profile.Name)
	}
	limit := int(snap.Orchestration.MaxChildren)
	if limit <= 0 {
		limit = DefaultMaxChildren
	}
	if live >= limit {
		e := Errorf(http.StatusTooManyRequests, api.CodeConcurrencyLimit, "The parent already has %d open children; its profile allows %d.", live, limit)
		e.Details = map[string]any{"maxChildren": limit}
		return e
	}
	t.s.ParentID, t.s.Depth = parent.ID, parent.Depth+1
	return nil
}

// SpawnRequest describes a child session and its first run.
type SpawnRequest struct {
	Profile        string
	Prompt         string
	Harness        string
	Model          string
	IdleTTLSeconds *int64
	WorkspaceID    string
	Ref            string
}

// Spawn creates a child session of the caller and its first run.
func (e *Engine) Spawn(ctx context.Context, c Caller, in SpawnRequest) (*Submission, error) {
	if strings.TrimSpace(in.Prompt) == "" {
		return nil, invalid("prompt is required")
	}
	if in.Profile == "" {
		return nil, invalid("profile is required")
	}
	if !slices.Contains(c.Orchestration.AllowedChildProfiles, in.Profile) {
		// Whether or not it exists: a parent learns nothing of other profiles.
		return nil, forbidden("This session may not spawn profile %q.", in.Profile)
	}
	session := map[string]any{"profile": in.Profile}
	harnessName := strings.TrimSpace(in.Harness)
	model := strings.TrimSpace(in.Model)
	if parent, err := e.store.GetSession(ctx, c.SessionID); err == nil {
		if harnessName == "" {
			harnessName = parent.Harness
			if model == "" {
				model = parent.Model
			}
		}
	}
	if harnessName != "" {
		session["harness"] = harnessName
	}
	if model != "" {
		session["model"] = model
	}
	if in.IdleTTLSeconds != nil {
		ttl := *in.IdleTTLSeconds
		// A parent agent asking for more than the child's profile allows
		// gets what it allows; it has no way to read the limit first.
		if profile, ok := e.profiles.Get(in.Profile); ok && ttl > profile.Limits.MaxIdleTTLSeconds {
			ttl = profile.Limits.MaxIdleTTLSeconds
		}
		session["lifecycle"] = map[string]any{"idleTtlSeconds": ttl}
	}
	if in.WorkspaceID != "" {
		workspace := map[string]any{"workspaceId": in.WorkspaceID}
		if in.Ref != "" {
			workspace["ref"] = in.Ref
		}
		session["workspace"] = workspace
	} else if in.Ref != "" {
		return nil, invalid("ref needs a workspaceId")
	}
	return e.submitAs(ctx, c, map[string]any{
		"threadId": ids.New("sess"), "runId": ids.New("run"), "protocolVersion": agui.ProtocolVersion,
		"messages":       []any{map[string]any{"id": ids.New("msg"), "role": "user", "content": in.Prompt}},
		"forwardedProps": map[string]any{"session": session},
	})
}

// submitAs submits a run on the caller's behalf.
func (e *Engine) submitAs(ctx context.Context, c Caller, body map[string]any) (*Submission, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := ParseRequest(raw)
	if err != nil {
		return nil, err
	}
	req.Parent = c.SessionID
	return e.Submit(ctx, c.Principal(), "", req)
}

// Child returns a child of the caller. Any other session does not exist as
// far as the caller is concerned.
func (e *Engine) Child(ctx context.Context, c Caller, sessionID string) (*store.Session, error) {
	s, err := e.store.GetSession(ctx, sessionID)
	if errors.Is(err, store.ErrNotFound) || (err == nil && s.ParentID != c.SessionID) {
		return nil, NotFound("child session", sessionID)
	}
	return s, err
}

// Children returns every child of a session, oldest first.
func (e *Engine) Children(ctx context.Context, parentID string) ([]*store.Session, error) {
	var out []*store.Session
	page := store.Page{Limit: 200}
	for {
		items, _, next, err := e.store.ListSessions(ctx, store.SessionFilter{ParentID: parentID}, page)
		if err != nil {
			return nil, err
		}
		out = append(out, items...)
		if next == "" {
			break
		}
		page.Cursor = next
	}
	slices.Reverse(out) // the list is newest first
	return out, nil
}

// Tree returns a session and everything spawned beneath it.
func (e *Engine) Tree(ctx context.Context, sessionID string) (api.SessionTreeNode, error) {
	s, err := e.store.GetSession(ctx, sessionID)
	if errors.Is(err, store.ErrNotFound) {
		return api.SessionTreeNode{}, NotFound("session", sessionID)
	}
	if err != nil {
		return api.SessionTreeNode{}, err
	}
	return e.tree(ctx, s)
}

func (e *Engine) tree(ctx context.Context, s *store.Session) (api.SessionTreeNode, error) {
	node := api.SessionTreeNode{Session: SessionView(s), Children: []api.SessionTreeNode{}}
	if s.Depth >= MaxDepth {
		return node, nil
	}
	children, err := e.Children(ctx, s.ID)
	if err != nil {
		return node, err
	}
	for _, child := range children {
		sub, err := e.tree(ctx, child)
		if err != nil {
			return node, err
		}
		node.Children = append(node.Children, sub)
	}
	return node, nil
}

// closeChildren closes the children of a session that has ended, and says
// which of them it could not close.
func (e *Engine) closeChildren(ctx context.Context, sessionID string) error {
	children, err := e.Children(ctx, sessionID)
	if err != nil {
		return err
	}
	var failed error
	for _, child := range children {
		if child.Status == api.SessionStatusClosed {
			continue
		}
		if _, err := e.Close(ctx, child.ID, true); err != nil {
			failed = errors.Join(failed, fmt.Errorf("close child %q: %w", child.ID, err))
		}
	}
	return failed
}

// orphaned closes the children of a session that has ended, behind whoever
// ended it. Stop waits for it, so it never runs on a store that has closed.
func (e *Engine) orphaned(sessionID string) {
	e.mu.Lock()
	if e.stopped {
		e.mu.Unlock()
		e.log.Warn("children not closed: the replica is stopping", "session", sessionID)
		return
	}
	e.wg.Add(1)
	e.mu.Unlock()
	go func() {
		defer e.wg.Done()
		ctx, cancel := context.WithTimeout(context.WithoutCancel(e.ctx), time.Minute)
		defer cancel()
		if err := e.closeChildren(ctx, sessionID); err != nil {
			e.log.Error("children not closed", "session", sessionID, "error", err)
		}
	}()
}

// ChildStatus is where a child and one of its runs stand.
type ChildStatus struct {
	Session *store.Session
	// Run is the run asked about, or the latest one; nil if there is none.
	Run *store.Run
	// Interrupts are the session's pending interrupts.
	Interrupts []*store.Interrupt
}

// Settled says there is nothing more to wait for: the run has ended, or
// the session is over.
func (c ChildStatus) Settled() bool {
	over := c.Session.Status == api.SessionStatusClosed || c.Session.Status == api.SessionStatusError
	return over || c.Run == nil || c.Run.FinishedAt != nil
}

// ChildStatus reports on a child. runID "" means its latest run.
func (e *Engine) ChildStatus(ctx context.Context, c Caller, sessionID, runID string) (ChildStatus, error) {
	s, err := e.Child(ctx, c, sessionID)
	if err != nil {
		return ChildStatus{}, err
	}
	out := ChildStatus{Session: s}
	if runID == "" {
		runID = s.LatestRunID
	}
	if runID != "" {
		out.Run, err = e.store.GetRun(ctx, sessionID, runID)
		if errors.Is(err, store.ErrNotFound) {
			return out, NotFound("run", runID)
		}
		if err != nil {
			return out, err
		}
	}
	if s.PendingInterruptCount > 0 {
		out.Interrupts, _, _, err = e.store.ListInterrupts(ctx, sessionID, store.Page{Limit: 100})
	}
	return out, err
}

// RunRef names a run of a child; RunID "" means the latest.
type RunRef struct{ SessionID, RunID string }

// WaitRuns blocks until every named run has ended, one of them stops for an
// interrupt, or the wait is over. It returns where each stands; done says
// whether the wait ended for a reason other than time. It ends with an error
// when the caller's own session does.
func (e *Engine) WaitRuns(ctx context.Context, c Caller, refs []RunRef, wait time.Duration) (out []ChildStatus, done bool, err error) {
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	// A run's end is an event of its session; nothing else in the fleet
	// wakes this wait.
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	wake := make(chan struct{}, 1)
	watched := map[string]bool{}
	for _, ref := range refs {
		if watched[ref.SessionID] {
			continue
		}
		watched[ref.SessionID] = true
		events, cancel := e.store.Subscribe(store.TopicSessionEvents(ref.SessionID))
		defer cancel()
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-events:
					select {
					case wake <- struct{}{}:
					default:
					}
				}
			}
		}()
	}
	poll := time.NewTicker(e.cfg.PollInterval)
	defer poll.Stop()
	for {
		parent, err := e.store.GetSession(ctx, c.SessionID)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return nil, false, err
		}
		if err != nil || parent.Status == api.SessionStatusClosed || parent.Status == api.SessionStatusError {
			return nil, false, conflict(api.CodeSessionClosed, "The calling session has ended.")
		}
		out, done = out[:0], true
		interrupted := false
		for _, ref := range refs {
			st, err := e.ChildStatus(ctx, c, ref.SessionID, ref.RunID)
			if err != nil {
				return nil, false, err
			}
			out = append(out, st)
			// Someone has to answer before this one goes on.
			interrupted = interrupted || (st.Run != nil && st.Run.Status == api.RunStatusInterrupted && len(st.Interrupts) > 0)
			done = done && st.Settled()
		}
		if done || interrupted {
			return out, true, nil
		}
		select {
		case <-ctx.Done():
			return out, false, ctx.Err()
		case <-deadline.C:
			return out, false, nil
		case <-wake:
		case <-poll.C:
		}
	}
}

// InterruptAnswer is one answer to a child's interrupt.
type InterruptAnswer struct {
	InterruptID string
	Status      string
	Payload     json.RawMessage
}

// ResolveChild answers a child's pending interrupts with a resuming run,
// if the caller's profile lets it.
func (e *Engine) ResolveChild(ctx context.Context, c Caller, sessionID string, answers []InterruptAnswer) (*Submission, error) {
	if !c.ResolveInterrupts {
		return nil, forbidden("This session's profile does not let it answer its children's interrupts.")
	}
	if _, err := e.Child(ctx, c, sessionID); err != nil {
		return nil, err
	}
	if len(answers) == 0 {
		return nil, invalid("answers is required")
	}
	history, err := e.Messages(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	resume := make([]any, len(answers))
	for i, a := range answers {
		entry := map[string]any{"interruptId": a.InterruptID, "status": a.Status}
		if a.Status == "" {
			entry["status"] = store.InterruptResolved
		}
		if len(a.Payload) > 0 {
			entry["payload"] = a.Payload
		}
		resume[i] = entry
	}
	return e.submitAs(ctx, c, map[string]any{
		"threadId": sessionID, "runId": ids.New("run"), "protocolVersion": agui.ProtocolVersion,
		"messages": history.Messages, "resume": resume,
	})
}

// CancelChild cancels a child's active run.
func (e *Engine) CancelChild(ctx context.Context, c Caller, sessionID string) (*store.Session, *store.Run, error) {
	if _, err := e.Child(ctx, c, sessionID); err != nil {
		return nil, nil, err
	}
	return e.Cancel(ctx, sessionID, "")
}

// CloseChild closes a child.
func (e *Engine) CloseChild(ctx context.Context, c Caller, sessionID string) (*store.Session, error) {
	if _, err := e.Child(ctx, c, sessionID); err != nil {
		return nil, err
	}
	return e.Close(ctx, sessionID, true)
}
