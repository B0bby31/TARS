// Package memory is the in-memory store, for tests and for running without a
// database. It has the same transactional behaviour as the PostgreSQL store.
package memory

import (
	"context"
	"encoding/json"
	"sort"
	"sync"
	"time"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

type sessionData struct {
	session    *store.Session
	runs       map[string]*store.Run
	events     []store.Event
	messages   []store.Message
	commands   []store.Command
	interrupts map[string]*store.Interrupt
	artifacts  map[string]*store.Artifact
	views      map[string]*store.View
}

// Store is an in-memory store.Store.
type Store struct {
	mu          sync.Mutex
	sessions    map[string]*sessionData
	fleet       []store.FleetEvent
	fleetAt     []time.Time // when each fleet event was written
	fleetHead   int64
	fleetPruned int64
	idempotency map[string]store.IdempotencyRecord
	harnesses   map[string]*store.HarnessRecord

	admission sync.Mutex
	hub       *store.Hub
	now       func() time.Time
}

// Option tunes a Store.
type Option func(*Store)

// WithClock sets the clock idempotency keys expire by and fleet events are
// aged by. The default is time.Now.
func WithClock(now func() time.Time) Option {
	return func(st *Store) {
		if now != nil {
			st.now = now
		}
	}
}

// New returns an empty store.
func New(opts ...Option) *Store {
	st := &Store{
		sessions:    map[string]*sessionData{},
		idempotency: map[string]store.IdempotencyRecord{},
		harnesses:   map[string]*store.HarnessRecord{},
		hub:         store.NewHub(),
		now:         time.Now,
	}
	for _, opt := range opts {
		opt(st)
	}
	return st
}

var _ store.Store = (*Store)(nil)

func idemKey(principal, path, key string) string { return principal + "\x00" + path + "\x00" + key }

// tx stages one change. Nothing is visible until commit.
type tx struct {
	st   *Store
	id   string
	base *sessionData // nil when the session does not exist

	session     *store.Session
	sessionPut  bool
	runs        map[string]*store.Run
	events      []store.Event
	nextSeq     int64
	messages    []store.Message
	messagesSet bool
	commands    []store.Command
	commandsSet bool
	interrupts  map[string]*store.Interrupt
	artifacts   map[string]*store.Artifact
	views       map[string]*store.View
	fleet       []stagedFleet
	idempotency []store.IdempotencyRecord
}

type stagedFleet struct {
	typ   string
	build func(seq int64) json.RawMessage
}

func (t *tx) Session() *store.Session { return t.session }

func (t *tx) PutSession(s *store.Session) {
	t.session = s
	t.sessionPut = true
}

func (t *tx) Run(runID string) (*store.Run, error) {
	if r, ok := t.runs[runID]; ok {
		return r, nil
	}
	if t.base != nil {
		if r, ok := t.base.runs[runID]; ok {
			return r.Clone(), nil
		}
	}
	return nil, store.ErrNotFound
}

func (t *tx) PutRun(r *store.Run) { t.runs[r.ID] = r }

func (t *tx) AppendEvent(runID string, typ agui.EventType, payload json.RawMessage) int64 {
	seq := t.nextSeq
	t.nextSeq++
	t.events = append(t.events, store.Event{SessionID: t.id, Seq: seq, RunID: runID, Type: typ, Payload: payload})
	return seq
}

// loadMessages copies the conversation on first use; messages are few
// compared with events.
func (t *tx) loadMessages() {
	if t.messagesSet {
		return
	}
	t.messagesSet = true
	if t.base != nil {
		t.messages = make([]store.Message, len(t.base.messages))
		for i, m := range t.base.messages {
			t.messages[i] = store.CloneMessage(m)
		}
	}
}

func (t *tx) MessageIndex() ([]store.MessageRef, error) {
	if !t.messagesSet && t.base != nil {
		refs := make([]store.MessageRef, len(t.base.messages))
		for i, m := range t.base.messages {
			refs[i] = store.RefOf(m.Message)
		}
		return refs, nil
	}
	refs := make([]store.MessageRef, len(t.messages))
	for i, m := range t.messages {
		refs[i] = store.RefOf(m.Message)
	}
	return refs, nil
}

func (t *tx) InsertMessage(m store.Message, after string) error {
	t.loadMessages()
	at := len(t.messages)
	if after != "" {
		at = -1
		for i := range t.messages {
			if t.messages[i].Message.ID == after {
				at = i + 1
			}
		}
		if at < 0 {
			return store.ErrNotFound
		}
	}
	t.messages = append(t.messages, store.Message{})
	copy(t.messages[at+1:], t.messages[at:])
	t.messages[at] = store.CloneMessage(m)
	return nil
}

func (t *tx) UpdateMessage(id string, mutate func(*agui.Message)) error {
	t.loadMessages()
	for i := range t.messages {
		if t.messages[i].Message.ID == id {
			mutate(&t.messages[i].Message)
			return nil
		}
	}
	return store.ErrNotFound
}

func (t *tx) Messages() ([]store.Message, error) {
	t.loadMessages()
	out := make([]store.Message, len(t.messages))
	for i, m := range t.messages {
		out[i] = store.CloneMessage(m)
	}
	return out, nil
}

func (t *tx) loadCommands() {
	if t.commandsSet {
		return
	}
	t.commandsSet = true
	if t.base != nil {
		t.commands = append([]store.Command(nil), t.base.commands...)
	}
}

func (t *tx) PutCommand(c store.Command) {
	t.loadCommands()
	t.commands = append(t.commands, c)
}

func (t *tx) Commands() ([]store.Command, error) {
	t.loadCommands()
	return append([]store.Command(nil), t.commands...), nil
}

func (t *tx) DeleteCommand(id string) {
	t.loadCommands()
	kept := t.commands[:0]
	for _, c := range t.commands {
		if c.ID != id {
			kept = append(kept, c)
		}
	}
	t.commands = kept
}

func (t *tx) PutInterrupt(i *store.Interrupt) { t.interrupts[i.ID] = i }

func (t *tx) Interrupts(status string) ([]*store.Interrupt, error) {
	seen := map[string]bool{}
	var out []*store.Interrupt
	for id, i := range t.interrupts {
		seen[id] = true
		if status == "" || i.Status == status {
			out = append(out, i)
		}
	}
	if t.base != nil {
		for id, i := range t.base.interrupts {
			if !seen[id] && (status == "" || i.Status == status) {
				out = append(out, i.Clone())
			}
		}
	}
	sort.Slice(out, func(a, b int) bool {
		if !out[a].CreatedAt.Equal(out[b].CreatedAt) {
			return out[a].CreatedAt.Before(out[b].CreatedAt)
		}
		return out[a].ID < out[b].ID
	})
	return out, nil
}

func (t *tx) PutView(v *store.View) { t.views[v.ID] = v }

func (t *tx) Views() ([]*store.View, error) {
	var out []*store.View
	for _, v := range t.views {
		out = append(out, v)
	}
	if t.base != nil {
		for id, v := range t.base.views {
			if _, staged := t.views[id]; !staged {
				out = append(out, v.Clone())
			}
		}
	}
	sortViews(out)
	return out, nil
}

func sortViews(out []*store.View) {
	sort.Slice(out, func(a, b int) bool {
		if !out[a].CreatedAt.Equal(out[b].CreatedAt) {
			return out[a].CreatedAt.Before(out[b].CreatedAt)
		}
		return out[a].ID < out[b].ID
	})
}

func (t *tx) PutArtifact(a *store.Artifact) { t.artifacts[a.ID] = a }

func (t *tx) Artifacts() ([]*store.Artifact, error) {
	var out []*store.Artifact
	for _, a := range t.artifacts {
		out = append(out, a)
	}
	if t.base != nil {
		for id, a := range t.base.artifacts {
			if _, staged := t.artifacts[id]; !staged {
				out = append(out, a.Clone())
			}
		}
	}
	sort.Slice(out, func(a, b int) bool {
		if !out[a].CreatedAt.Equal(out[b].CreatedAt) {
			return out[a].CreatedAt.Before(out[b].CreatedAt)
		}
		return out[a].ID < out[b].ID
	})
	return out, nil
}

func (t *tx) AppendFleet(typ string, build func(seq int64) json.RawMessage) {
	t.fleet = append(t.fleet, stagedFleet{typ: typ, build: build})
}

func (t *tx) Idempotency(principal, path, key string) (*store.IdempotencyRecord, error) {
	for _, rec := range t.idempotency {
		if rec.Principal == principal && rec.Path == path && rec.Key == key {
			c := rec
			return &c, nil
		}
	}
	if rec, ok := t.st.idempotency[idemKey(principal, path, key)]; ok && rec.ExpiresAt.After(t.st.now()) {
		return &rec, nil
	}
	return nil, store.ErrNotFound
}

func (t *tx) PutIdempotency(rec store.IdempotencyRecord) { t.idempotency = append(t.idempotency, rec) }

func (t *tx) Parent(id string) (*store.Session, int, error) {
	parent := t.st.sessions[id]
	if parent == nil {
		return nil, 0, store.ErrNotFound
	}
	n := 0
	for _, d := range t.st.sessions {
		if s := d.session; s.ParentID == id && s.Status != api.SessionStatusClosed && s.Status != api.SessionStatusError {
			n++
		}
	}
	return parent.session.Clone(), n, nil
}

// WithSession implements store.Store.
func (st *Store) WithSession(ctx context.Context, sessionID string, fn func(store.SessionTx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	st.mu.Lock()
	t := &tx{st: st, id: sessionID, base: st.sessions[sessionID], nextSeq: 1,
		runs: map[string]*store.Run{}, interrupts: map[string]*store.Interrupt{}, artifacts: map[string]*store.Artifact{}, views: map[string]*store.View{}}
	if t.base != nil {
		t.session = t.base.session.Clone()
		t.nextSeq = t.session.NextSeq
	}
	if err := fn(t); err != nil {
		st.mu.Unlock()
		return err
	}
	topics := st.commit(t)
	st.mu.Unlock()
	for _, topic := range topics {
		st.hub.Wake(topic)
	}
	return nil
}

// commit applies a transaction. The caller holds st.mu.
func (st *Store) commit(t *tx) []string {
	var topics []string
	d := t.base
	if d == nil {
		if !t.sessionPut {
			return nil // nothing can exist without its session
		}
		d = &sessionData{runs: map[string]*store.Run{}, interrupts: map[string]*store.Interrupt{}, artifacts: map[string]*store.Artifact{}, views: map[string]*store.View{}}
		st.sessions[t.id] = d
	}
	if t.session != nil {
		t.session.NextSeq = t.nextSeq
		d.session = t.session.Clone()
		if d.session.Status == api.SessionStatusQueued {
			topics = append(topics, store.TopicAdmission)
		}
	}
	for id, r := range t.runs {
		d.runs[id] = r.Clone()
	}
	if len(t.events) > 0 {
		d.events = append(d.events, t.events...)
		topics = append(topics, store.TopicSessionEvents(t.id))
	}
	if t.messagesSet {
		d.messages = t.messages
	}
	if t.commandsSet {
		if len(t.commands) > 0 {
			topics = append(topics, store.TopicSessionCommands(t.id))
		}
		d.commands = append([]store.Command(nil), t.commands...)
	}
	for id, i := range t.interrupts {
		d.interrupts[id] = i.Clone()
	}
	for id, a := range t.artifacts {
		d.artifacts[id] = a.Clone()
	}
	for id, v := range t.views {
		d.views[id] = v.Clone()
	}
	for _, rec := range t.idempotency {
		st.idempotency[idemKey(rec.Principal, rec.Path, rec.Key)] = rec
	}
	for _, f := range t.fleet {
		st.fleetHead++
		st.fleet = append(st.fleet, store.FleetEvent{Seq: st.fleetHead, Type: f.typ, SessionID: t.id, Payload: f.build(st.fleetHead)})
		st.fleetAt = append(st.fleetAt, st.now())
	}
	if len(t.fleet) > 0 {
		topics = append(topics, store.TopicFleet)
	}
	return topics
}

// WithAdmission implements store.Store.
func (st *Store) WithAdmission(ctx context.Context, fn func() error) error {
	st.admission.Lock()
	defer st.admission.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn()
}

// GetSession implements store.Store.
func (st *Store) GetSession(_ context.Context, sessionID string) (*store.Session, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	d, ok := st.sessions[sessionID]
	if !ok {
		return nil, store.ErrNotFound
	}
	return d.session.Clone(), nil
}

// ListSessions implements store.Store.
func (st *Store) ListSessions(_ context.Context, f store.SessionFilter, p store.Page) ([]*store.Session, int64, string, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	var all []*store.Session
	for _, d := range st.sessions {
		if store.MatchSession(d.session, f) {
			all = append(all, d.session)
		}
	}
	sort.Slice(all, func(i, j int) bool { return store.NewerSession(all[i], all[j]) })
	page, next, err := store.PageByTime(all, p, func(s *store.Session) (time.Time, string) { return s.CreatedAt, s.ID })
	if err != nil {
		return nil, 0, "", err
	}
	out := make([]*store.Session, len(page))
	for i, s := range page {
		out[i] = s.Clone()
	}
	return out, st.fleetHead, next, nil
}

// CountSessions implements store.Store.
func (st *Store) CountSessions(_ context.Context, statuses ...api.SessionStatus) (int, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	n := 0
	for _, d := range st.sessions {
		for _, s := range statuses {
			if d.session.Status == s {
				n++
				break
			}
		}
	}
	return n, nil
}

// QueuedSessions implements store.Store.
func (st *Store) QueuedSessions(_ context.Context, limit int) ([]string, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	var queued []*store.Session
	for _, d := range st.sessions {
		if d.session.Status == api.SessionStatusQueued {
			queued = append(queued, d.session)
		}
	}
	sort.Slice(queued, func(i, j int) bool {
		a, b := queued[i], queued[j]
		at, bt := a.CreatedAt, b.CreatedAt
		if a.QueuedAt != nil {
			at = *a.QueuedAt
		}
		if b.QueuedAt != nil {
			bt = *b.QueuedAt
		}
		if !at.Equal(bt) {
			return at.Before(bt)
		}
		return a.ID < b.ID
	})
	var ids []string
	for _, s := range queued {
		if limit > 0 && len(ids) >= limit {
			break
		}
		ids = append(ids, s.ID)
	}
	return ids, nil
}

// DueSessions implements store.Store.
func (st *Store) DueSessions(_ context.Context, now time.Time, limit int) ([]string, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	var ids []string
	for id, d := range st.sessions {
		if d.session.NextDeadlineAt != nil && !d.session.NextDeadlineAt.After(now) {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	if limit > 0 && len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}

// GetRun implements store.Store.
func (st *Store) GetRun(_ context.Context, sessionID, runID string) (*store.Run, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	d, ok := st.sessions[sessionID]
	if !ok {
		return nil, store.ErrNotFound
	}
	r, ok := d.runs[runID]
	if !ok {
		return nil, store.ErrNotFound
	}
	return r.Clone(), nil
}

// ListRuns implements store.Store.
func (st *Store) ListRuns(_ context.Context, sessionID string, p store.Page) ([]*store.Run, string, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	d, ok := st.sessions[sessionID]
	if !ok {
		return nil, "", store.ErrNotFound
	}
	after, err := store.DecodeOrdinalCursor(p.Cursor)
	if err != nil {
		return nil, "", err
	}
	var runs []*store.Run
	for _, r := range d.runs {
		if r.Ordinal > after {
			runs = append(runs, r)
		}
	}
	sort.Slice(runs, func(i, j int) bool { return runs[i].Ordinal < runs[j].Ordinal })
	next := ""
	if p.Limit > 0 && len(runs) > p.Limit {
		runs = runs[:p.Limit]
		next = store.EncodeOrdinalCursor(runs[len(runs)-1].Ordinal)
	}
	out := make([]*store.Run, len(runs))
	for i, r := range runs {
		out[i] = r.Clone()
	}
	return out, next, nil
}

// ListMessages implements store.Store.
func (st *Store) ListMessages(_ context.Context, sessionID string, beforeSeq int64) ([]agui.Message, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	d, ok := st.sessions[sessionID]
	if !ok {
		return nil, store.ErrNotFound
	}
	var out []agui.Message
	for _, m := range d.messages {
		if beforeSeq > 0 && m.Seq >= beforeSeq {
			continue
		}
		out = append(out, store.CloneMessage(m).Message)
	}
	return out, nil
}

// ReadEvents implements store.Store.
func (st *Store) ReadEvents(_ context.Context, sessionID string, afterSeq int64, limit int) ([]store.Event, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	d, ok := st.sessions[sessionID]
	if !ok {
		return nil, store.ErrNotFound
	}
	start := sort.Search(len(d.events), func(i int) bool { return d.events[i].Seq > afterSeq })
	end := len(d.events)
	if limit > 0 && end-start > limit {
		end = start + limit
	}
	return append([]store.Event(nil), d.events[start:end]...), nil
}

// ListInterrupts implements store.Store.
func (st *Store) ListInterrupts(_ context.Context, sessionID string, p store.Page) ([]*store.Interrupt, int64, string, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	var all []*store.Interrupt
	for id, d := range st.sessions {
		if sessionID != "" && id != sessionID {
			continue
		}
		for _, i := range d.interrupts {
			if i.Status == store.InterruptPending {
				all = append(all, i)
			}
		}
	}
	sort.Slice(all, func(i, j int) bool {
		if !all[i].CreatedAt.Equal(all[j].CreatedAt) {
			return all[i].CreatedAt.After(all[j].CreatedAt)
		}
		return all[i].ID > all[j].ID
	})
	page, next, err := store.PageByTime(all, p, func(i *store.Interrupt) (time.Time, string) { return i.CreatedAt, i.ID })
	if err != nil {
		return nil, 0, "", err
	}
	out := make([]*store.Interrupt, len(page))
	for i, in := range page {
		out[i] = in.Clone()
	}
	return out, st.fleetHead, next, nil
}

// ListViews implements store.Store.
func (st *Store) ListViews(_ context.Context, sessionID string) ([]*store.View, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	d, ok := st.sessions[sessionID]
	if !ok {
		return nil, store.ErrNotFound
	}
	var out []*store.View
	for _, v := range d.views {
		out = append(out, v.Clone())
	}
	sortViews(out)
	return out, nil
}

// GetArtifact implements store.Store.
func (st *Store) GetArtifact(_ context.Context, sessionID, artifactID string) (*store.Artifact, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	d, ok := st.sessions[sessionID]
	if !ok {
		return nil, store.ErrNotFound
	}
	a, ok := d.artifacts[artifactID]
	if !ok {
		return nil, store.ErrNotFound
	}
	return a.Clone(), nil
}

// ListArtifacts implements store.Store.
func (st *Store) ListArtifacts(_ context.Context, sessionID string, p store.Page) ([]*store.Artifact, string, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	d, ok := st.sessions[sessionID]
	if !ok {
		return nil, "", store.ErrNotFound
	}
	var all []*store.Artifact
	for _, a := range d.artifacts {
		if a.Status == store.ArtifactReady {
			all = append(all, a)
		}
	}
	sort.Slice(all, func(i, j int) bool {
		if !all[i].CreatedAt.Equal(all[j].CreatedAt) {
			return all[i].CreatedAt.After(all[j].CreatedAt)
		}
		return all[i].ID > all[j].ID
	})
	page, next, err := store.PageByTime(all, p, func(a *store.Artifact) (time.Time, string) { return a.CreatedAt, a.ID })
	if err != nil {
		return nil, "", err
	}
	out := make([]*store.Artifact, len(page))
	for i, a := range page {
		out[i] = a.Clone()
	}
	return out, next, nil
}

// ReadFleetEvents implements store.Store.
func (st *Store) ReadFleetEvents(_ context.Context, afterSeq int64, limit int) ([]store.FleetEvent, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	start := sort.Search(len(st.fleet), func(i int) bool { return st.fleet[i].Seq > afterSeq })
	end := len(st.fleet)
	if limit > 0 && end-start > limit {
		end = start + limit
	}
	return append([]store.FleetEvent(nil), st.fleet[start:end]...), nil
}

// FleetWatermark implements store.Store.
func (st *Store) FleetWatermark(context.Context) (int64, int64, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.fleetHead, st.fleetPruned, nil
}

// GetHarness implements store.Store.
func (st *Store) GetHarness(_ context.Context, name string) (*store.HarnessRecord, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	h, ok := st.harnesses[name]
	if !ok {
		return nil, store.ErrNotFound
	}
	return h.Clone(), nil
}

// ListHarnesses implements store.Store.
func (st *Store) ListHarnesses(_ context.Context) ([]*store.HarnessRecord, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	out := make([]*store.HarnessRecord, 0, len(st.harnesses))
	for _, h := range st.harnesses {
		out = append(out, h.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Harness < out[j].Harness })
	return out, nil
}

// PutHarness implements store.Store.
func (st *Store) PutHarness(_ context.Context, h *store.HarnessRecord) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.harnesses[h.Harness] = h.Clone()
	return nil
}

// DeleteHarness implements store.Store.
func (st *Store) DeleteHarness(_ context.Context, name string) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	if _, ok := st.harnesses[name]; !ok {
		return store.ErrNotFound
	}
	delete(st.harnesses, name)
	return nil
}

// Prune implements store.Store.
func (st *Store) Prune(_ context.Context, r store.Retention) (store.Pruned, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	var out store.Pruned
	closedBefore := func(s *store.Session, age time.Duration) bool {
		return age > 0 && s.ClosedAt != nil && s.ClosedAt.Before(r.Now.Add(-age))
	}
	for id, d := range st.sessions {
		if closedBefore(d.session, r.Sessions) {
			delete(st.sessions, id)
			out.Sessions++
			// A key outlives its session only to answer a replay with a
			// conflict, so the keys go with the session they point at.
			for key, rec := range st.idempotency {
				if rec.SessionID == id {
					delete(st.idempotency, key)
					out.IdempotencyKeys++
				}
			}
			continue
		}
		if closedBefore(d.session, r.Events) && len(d.events) > 0 {
			out.Events += int64(len(d.events))
			d.session.PrunedThroughSeq = d.session.NextSeq - 1
			d.events = nil
		}
	}
	if r.Fleet > 0 {
		cut := 0
		for cut < len(st.fleet) && st.fleetAt[cut].Before(r.Now.Add(-r.Fleet)) {
			cut++
		}
		if cut > 0 {
			st.fleetPruned = st.fleet[cut-1].Seq
			st.fleet, st.fleetAt = st.fleet[cut:], st.fleetAt[cut:]
			out.FleetEvents = int64(cut)
		}
	}
	for key, rec := range st.idempotency {
		if !rec.ExpiresAt.After(r.Now) {
			delete(st.idempotency, key)
			out.IdempotencyKeys++
		}
	}
	return out, nil
}

// Subscribe implements store.Store.
func (st *Store) Subscribe(topic string) (<-chan struct{}, func()) { return st.hub.Subscribe(topic) }

// Wake implements store.Store.
func (st *Store) Wake(topic string) { st.hub.Wake(topic) }

// Close implements store.Store.
func (st *Store) Close() {}
