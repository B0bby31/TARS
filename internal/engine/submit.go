package engine

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"

	"github.com/b0bby31/tars/internal/harness"
	"github.com/b0bby31/tars/internal/ids"
	"github.com/b0bby31/tars/internal/resulttool"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// DefaultProfile is used by a request that names none.
const DefaultProfile = "default"

// DefaultHarness is used when neither the request, profile, nor engine config
// names a harness.
const DefaultHarness = "default"

// idempotencyPath scopes Idempotency-Key records to their endpoint.
const idempotencyPath = "POST /v1/sessions"

// Submission is an accepted run.
type Submission struct {
	Session *store.Session
	Run     *store.Run
	// AfterSeq is the cursor from which the session's events are this run's.
	AfterSeq int64
}

func conflict(code, format string, args ...any) *Error {
	return Errorf(http.StatusConflict, code, format, args...)
}

// Submit accepts a run, creating the session when the thread is new. A
// request seen before returns what it created the first time.
func (e *Engine) Submit(ctx context.Context, principal, idempotencyKey string, req *Request) (*Submission, error) {
	caps := e.Capabilities()
	in := &req.Input
	switch {
	case len(in.Resume) > 0 && !caps.Interrupts:
		return nil, unsupported("resume (interrupts)")
	case req.Options.Workspace != nil && !caps.Workspaces:
		return nil, unsupported("workspace selection (workspaces)")
	case req.Options.Lifecycle != nil && req.Options.Lifecycle.OnIdle == api.OnIdleHibernate && !caps.Hibernation:
		return nil, unsupported("lifecycle.onIdle \"hibernate\" (hibernation)")
	}

	var catalog map[string]*store.HarnessRecord
	if caps.Harnesses {
		records, err := e.store.ListHarnesses(ctx)
		if err != nil {
			return nil, err
		}
		catalog = make(map[string]*store.HarnessRecord, len(records))
		for _, rec := range records {
			catalog[rec.Harness] = rec
		}
	}

	// The queue's cap is checked under the admission lock, so that requests
	// arriving together are counted one at a time. Only a request that
	// would join the queue pays for the lock: it is sent back for it.
	limit := e.cfg.MaxQueuedSessions
	out, err := e.submit(ctx, principal, idempotencyKey, req, limit <= 0, false, catalog)
	if errors.Is(err, errQueueUncounted) {
		err = e.store.WithAdmission(ctx, func() error {
			queued, err := e.store.CountSessions(ctx, api.SessionStatusQueued)
			if err != nil {
				return err
			}
			out, err = e.submit(ctx, principal, idempotencyKey, req, true, queued >= limit, catalog)
			return err
		})
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

// errQueueUncounted sends a submission that would join the admission queue
// back to count it first.
var errQueueUncounted = errors.New("engine: the admission queue has not been counted")

// submit is Submit as one state change. counted says the admission queue
// was counted, under the admission lock, and queueFull what came of it.
func (e *Engine) submit(ctx context.Context, principal, idempotencyKey string, req *Request, counted, queueFull bool, catalog map[string]*store.HarnessRecord) (*Submission, error) {
	in := &req.Input
	// queue lets a session into the admission queue, or does not.
	queue := func() error {
		switch {
		case !counted:
			return errQueueUncounted
		case queueFull:
			return Errorf(http.StatusTooManyRequests, api.CodeConcurrencyLimit, "The admission queue is full.")
		}
		return nil
	}
	var out *Submission
	err := e.update(ctx, in.ThreadID, func(t *txn) error {
		out = &Submission{}
		replay := func(runID string) error {
			run, err := t.tx.Run(runID)
			if err != nil {
				return err
			}
			out.Session, out.Run = t.s, run
			out.AfterSeq = t.s.NextSeq - 1
			if run.StartSeq > 0 {
				out.AfterSeq = run.StartSeq - 1
			}
			return nil
		}

		if idempotencyKey != "" {
			rec, err := t.tx.Idempotency(principal, idempotencyPath, idempotencyKey)
			switch {
			case err == nil && (rec.RequestHash != req.Hash || t.s == nil):
				return conflict(api.CodeIdempotencyConflict, "Idempotency-Key was already used with a different request.")
			case err == nil:
				return replay(rec.RunID)
			case !errors.Is(err, store.ErrNotFound):
				return err
			}
		}
		if t.s != nil {
			run, err := t.tx.Run(in.RunID)
			switch {
			case err == nil && run.RequestHash == req.Hash:
				return replay(run.ID)
			case err == nil:
				return conflict(api.CodeRunIDConflict, "Run %q already exists in this session with a different request body.", in.RunID)
			case !errors.Is(err, store.ErrNotFound):
				return err
			}
		}

		var known []string
		if t.s == nil {
			if err := queue(); err != nil {
				return err
			}
			if err := t.createSession(principal, req, catalog); err != nil {
				return err
			}
		} else {
			if err := t.checkExisting(req); err != nil {
				return err
			}
			if t.s.Status == api.SessionStatusHibernated {
				// Waking joins the queue like a new session.
				if err := queue(); err != nil {
					return err
				}
			}
			index, err := t.tx.MessageIndex()
			if err != nil {
				return err
			}
			for _, ref := range index {
				known = append(known, ref.ID)
			}
		}

		// The request must repeat the conversation so far, by id and order.
		for i, id := range known {
			if i >= len(in.Messages) || in.Messages[i].ID != id {
				got := any(nil)
				if i < len(in.Messages) {
					got = in.Messages[i].ID
				}
				e := conflict(api.CodeHistoryMismatch, "messages does not match the session's history at index %d; fetch GET /v1/sessions/%s/messages.", i, in.ThreadID)
				e.Details = map[string]any{"index": i, "expectedMessageId": id, "receivedMessageId": got}
				return e
			}
		}
		fresh := in.Messages[len(known):]
		if len(fresh) == 0 && len(in.Resume) == 0 {
			return invalid("messages carries nothing new for the agent to act on")
		}
		if err := t.resume(in.Resume, in.RunID, principal, len(fresh) > 0); err != nil {
			return err
		}

		trimmed := *in
		trimmed.Messages = fresh
		stored, err := json.Marshal(trimmed)
		if err != nil {
			return err
		}
		t.s.RunOrdinal++
		run := &store.Run{
			SessionID: t.s.ID, ID: in.RunID, Ordinal: t.s.RunOrdinal, ParentRunID: in.ParentRunID,
			Status: api.RunStatusQueued, CreatedAt: t.now, RequestHash: req.Hash, Input: stored,
		}
		t.tx.PutRun(run)
		t.fleetRun(run)
		kind := store.CommandPrompt
		if len(in.Resume) > 0 {
			kind = store.CommandResume
		}
		t.tx.PutCommand(store.Command{ID: ids.New("cmd"), SessionID: t.s.ID, Kind: kind, RunID: run.ID, CreatedAt: t.now})
		if idempotencyKey != "" {
			t.tx.PutIdempotency(store.IdempotencyRecord{
				Principal: principal, Path: idempotencyPath, Key: idempotencyKey, RequestHash: req.Hash,
				SessionID: t.s.ID, RunID: run.ID, ExpiresAt: t.now.Add(e.cfg.IdempotencyTTL),
			})
		}

		t.s.ActiveRunID, t.s.LatestRunID = run.ID, run.ID
		switch t.s.Status {
		case api.SessionStatusIdle, api.SessionStatusAwaitingInterrupt:
			t.setStatus(api.SessionStatusRunning)
		case api.SessionStatusHibernated:
			// Waking goes through admission like a new session.
			t.setStatus(api.SessionStatusQueued)
			t.s.QueuedAt = &t.now
		}
		t.touch()
		out.Session, out.Run, out.AfterSeq = t.s, run, t.s.NextSeq-1
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// createSession builds the session row for a new thread.
func (t *txn) createSession(principal string, req *Request, catalog map[string]*store.HarnessRecord) error {
	name := DefaultProfile
	if req.Options.Profile != nil {
		name = *req.Options.Profile
	}
	profile, ok := t.e.profiles.Get(name)
	if !ok {
		// POST /v1/sessions documents no 404, so an unknown profile is an
		// invalid option.
		e := invalid("profile %q does not exist", name)
		e.Details = map[string]any{"profile": name}
		return e
	}
	if !profile.Runnable {
		e := Errorf(http.StatusUnprocessableEntity, api.CodeProfileNotRunnable, "Profile %q cannot run at the moment.", name)
		e.Details = map[string]any{"profile": name, "problems": append([]string{}, profile.Problems...)}
		return e
	}
	lifecycle, lerr := resolveLifecycle(profile.Limits, req.Options.Lifecycle)
	if lerr != nil {
		return lerr
	}
	if lifecycle.OnIdle == api.OnIdleHibernate && !ProfileHibernates(profile) {
		e := invalid("profile %q does not hibernate; lifecycle.onIdle must be \"close\"", name)
		e.Details = map[string]any{"profile": name}
		return e
	}
	snapshot, err := t.e.snapshotOf(profile)
	if err != nil {
		return err
	}
	harnessName, model, herr := resolveHarnessAndModel(profile, req.Options, t.e.cfg.DefaultHarness, t.e.Capabilities().Harnesses, catalog)
	if herr != nil {
		return herr
	}
	expires := t.now.Add(seconds(lifecycle.MaxLifetimeSeconds))
	t.s = &store.Session{
		ID: req.Input.ThreadID, Profile: name, Harness: harnessName, Model: model, Status: api.SessionStatusQueued, Lifecycle: lifecycle,
		CreatedBy: principal, CreatedAt: t.now, ExpiresAt: &expires, QueuedAt: &t.now,
		ProfileSnapshot: snapshot, NextSeq: 1,
	}
	if req.Parent != "" {
		if err := t.adopt(req.Parent, profile); err != nil {
			return err
		}
	}
	return t.e.placeWorkspace(t.s, profile, req.Options.Workspace)
}

func resolveHarnessAndModel(profile api.Profile, opts api.SessionOptions, defaultHarness string, harnessesEnabled bool, catalog map[string]*store.HarnessRecord) (string, string, *Error) {
	harnessName := ""
	if opts.Harness != nil && *opts.Harness != "" {
		harnessName = *opts.Harness
	} else if profile.Defaults != nil && profile.Defaults.Harness != "" {
		harnessName = profile.Defaults.Harness
	} else if defaultHarness != "" {
		harnessName = defaultHarness
	}

	if !harnessesEnabled {
		if harnessName == "" {
			harnessName = DefaultHarness
		}
		if len(profile.AllowedHarnesses) > 0 && !slices.Contains(profile.AllowedHarnesses, harnessName) {
			e := invalid("harness %q is not allowed for profile %q", harnessName, profile.Name)
			e.Details = map[string]any{"harness": harnessName, "profile": profile.Name}
			return "", "", e
		}
		model := ""
		if opts.Model != nil && *opts.Model != "" {
			model = *opts.Model
		} else if profile.Defaults != nil && profile.Defaults.Model != "" {
			model = profile.Defaults.Model
		}
		return harnessName, model, nil
	}

	if harnessName == "" {
		for _, candidate := range harness.SupportedNames() {
			if len(profile.AllowedHarnesses) > 0 && !slices.Contains(profile.AllowedHarnesses, candidate) {
				continue
			}
			if rec := catalog[candidate]; rec != nil && rec.Status == api.HarnessAuthStatusAuthenticated {
				harnessName = candidate
				break
			}
		}
		if harnessName == "" {
			return "", "", Errorf(http.StatusUnprocessableEntity, api.CodeHarnessNotAuthenticated, "no authenticated harness is available for profile %q", profile.Name)
		}
	}
	if !harness.Supported(harnessName) {
		e := invalid("harness %q is not supported", harnessName)
		e.Details = map[string]any{"harness": harnessName}
		return "", "", e
	}
	if len(profile.AllowedHarnesses) > 0 && !slices.Contains(profile.AllowedHarnesses, harnessName) {
		e := invalid("harness %q is not allowed for profile %q", harnessName, profile.Name)
		e.Details = map[string]any{"harness": harnessName, "profile": profile.Name}
		return "", "", e
	}
	rec := catalog[harnessName]
	if rec == nil || rec.Status != api.HarnessAuthStatusAuthenticated {
		e := Errorf(http.StatusUnprocessableEntity, api.CodeHarnessNotAuthenticated, "harness %q is not authenticated", harnessName)
		e.Details = map[string]any{"harness": harnessName}
		return "", "", e
	}

	model := ""
	if opts.Model != nil && *opts.Model != "" {
		model = *opts.Model
	} else if profile.Defaults != nil && profile.Defaults.Model != "" && (profile.Defaults.Harness == "" || profile.Defaults.Harness == harnessName) {
		model = profile.Defaults.Model
	} else if rec.DefaultModel != "" {
		model = rec.DefaultModel
	}
	if model != "" {
		found := false
		for _, m := range rec.Models {
			if m.ModelID == model {
				found = true
				break
			}
		}
		if !found {
			e := invalid("model %q is not available for harness %q", model, harnessName)
			e.Details = map[string]any{"harness": harnessName, "model": model}
			return "", "", e
		}
	}
	return harnessName, model, nil
}

// checkExisting applies the rules for a run on a session that exists.
func (t *txn) checkExisting(req *Request) error {
	s := t.s
	if req.Parent != "" && s.ParentID != req.Parent {
		return forbidden("Session %q is not a child of the caller.", s.ID)
	}
	switch {
	case s.Status == api.SessionStatusClosed || s.Status == api.SessionStatusError:
		return conflict(api.CodeSessionClosed, "Session %q is %s and accepts no further runs.", s.ID, s.Status)
	case s.ActiveRunID != "":
		e := conflict(api.CodeRunAlreadyActive, "Run %q is still active in this session.", s.ActiveRunID)
		e.Details = map[string]any{"activeRunId": s.ActiveRunID}
		return e
	}
	// Session options are fixed at creation; repeating them is allowed.
	o := req.Options
	if o.Profile != nil && *o.Profile != s.Profile {
		return invalid("forwardedProps.session.profile cannot change on an existing session (it is %q)", s.Profile)
	}
	if o.Harness != nil && *o.Harness != "" && *o.Harness != s.Harness {
		return invalid("forwardedProps.session.harness cannot change on an existing session (it is %q)", s.Harness)
	}
	if o.Model != nil && *o.Model != "" && *o.Model != s.Model {
		return invalid("forwardedProps.session.model cannot change on an existing session (it is %q)", s.Model)
	}
	if w := o.Workspace; w != nil {
		if s.Workspace == nil || w.WorkspaceID != s.Workspace.WorkspaceID ||
			(w.Ref != "" && w.Ref != s.Workspace.Ref) || (w.BranchPrefix != "" && w.BranchPrefix != s.Workspace.BranchPrefix) {
			return invalid("forwardedProps.session.workspace cannot change on an existing session")
		}
	}
	if l := o.Lifecycle; l != nil {
		var profile api.Profile
		if err := json.Unmarshal(s.ProfileSnapshot, &profile); err != nil {
			return err
		}
		same := func(v *int64, current int64) bool { return v == nil || *v == current }
		if !same(l.RunTimeoutSeconds, s.Lifecycle.RunTimeoutSeconds) || !same(l.IdleTTLSeconds, s.Lifecycle.IdleTTLSeconds) ||
			(l.MaxLifetimeSeconds != nil && min(*l.MaxLifetimeSeconds, profile.Limits.MaxLifetimeSeconds) != s.Lifecycle.MaxLifetimeSeconds) ||
			(l.OnIdle != "" && l.OnIdle != s.Lifecycle.OnIdle) {
			return invalid("forwardedProps.session.lifecycle cannot change on an existing session")
		}
	}
	return nil
}

// resume validates the resume entries of a run against the session's
// pending interrupts and, when they hold, records the answers. A session
// awaiting an interrupt accepts nothing else.
func (t *txn) resume(resume []agui.ResumeEntry, runID, principal string, addsMessages bool) error {
	if t.s.Status != api.SessionStatusAwaitingInterrupt {
		if len(resume) > 0 {
			return invalid("resume was sent, but the session has no pending interrupt")
		}
		return nil
	}
	pending, err := t.pendingInterrupts()
	if err != nil {
		return err
	}
	byID := map[string]*store.Interrupt{}
	for _, i := range pending {
		byID[i.ID] = i
	}
	covered := map[string]bool{}
	for n, r := range resume {
		i := byID[r.InterruptID]
		if i == nil {
			// POST /v1/sessions documents no 404.
			e := invalid("resume[%d].interruptId %q is not a pending interrupt of this session", n, r.InterruptID)
			e.Details = map[string]any{"interruptId": r.InterruptID}
			return e
		}
		covered[i.ID] = true
		if r.Status != store.InterruptResolved {
			continue
		}
		if i.ExpiresAt != nil && !t.now.Before(*i.ExpiresAt) {
			e := Errorf(http.StatusGone, api.CodeInterruptExpired, "Interrupt %q expired; it can only be abandoned with status \"cancelled\".", i.ID)
			e.Details = map[string]any{"interruptId": i.ID, "expiresAt": rfc3339(*i.ExpiresAt)}
			return e
		}
		if err := checkPayload(i.Interrupt.ResponseSchema, r.Payload); err != nil {
			e := invalid("resume[%d].payload does not match the interrupt's responseSchema: %v", n, err)
			e.Details = map[string]any{"interruptId": i.ID}
			return e
		}
	}
	var missing []string
	for _, i := range pending {
		if !covered[i.ID] {
			missing = append(missing, i.ID)
		}
	}
	if len(missing) > 0 {
		e := invalid("the session is awaiting an interrupt; resume must cover every pending interrupt")
		e.Details = map[string]any{"uncoveredInterruptIds": missing}
		return e
	}
	if addsMessages {
		// The agent's turn is waiting for these answers and takes no prompt.
		return invalid("a run that resumes an interrupt cannot add messages")
	}
	// Abandoning one question abandons the turn and with it the others,
	// whatever was answered to them: the agent hears none of it, and the
	// record says so.
	abandoned := false
	for _, r := range resume {
		abandoned = abandoned || r.Status != store.InterruptResolved
	}
	for _, r := range resume {
		status := r.Status
		if abandoned {
			status = store.InterruptCancelled
		}
		t.closeInterrupt(byID[r.InterruptID], status, runID, principal)
	}
	return nil
}

// checkPayload validates a resume payload against an interrupt's
// responseSchema. An interrupt without a schema takes any payload.
func checkPayload(schema map[string]any, payload json.RawMessage) error {
	if len(schema) == 0 {
		return nil
	}
	if len(payload) == 0 {
		return errors.New("payload is required")
	}
	raw, err := json.Marshal(schema)
	if err != nil {
		return err
	}
	compiled, err := resulttool.Compile(raw)
	if err != nil {
		return nil // a schema that does not compile cannot be held against the client
	}
	return resulttool.Validate(compiled, payload)
}
