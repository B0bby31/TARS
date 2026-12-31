// Package store defines the durable state behind the API and its in-memory
// and PostgreSQL implementations.
//
// Everything ordered within a session happens inside WithSession, which holds
// that session's lock: appending events, changing status, queueing commands.
// One call is one atomic state change. Replicas meet only here.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

var (
	// ErrNotFound means the addressed row does not exist.
	ErrNotFound = errors.New("store: not found")
	// ErrExists means a row with the same key already exists.
	ErrExists = errors.New("store: already exists")
	// ErrInvalidCursor means a pagination cursor could not be decoded.
	ErrInvalidCursor = errors.New("store: invalid cursor")
)

// Session is a session row: the API resource plus internal columns.
type Session struct {
	ID                    string
	ParentID              string
	Depth                 int
	Profile               string
	Harness               string
	Model                 string
	Status                api.SessionStatus
	Workspace             *api.SessionWorkspace
	Lifecycle             api.Lifecycle
	ActiveRunID           string
	LatestRunID           string
	PendingInterruptCount int
	Usage                 []agui.TokenUsage
	CreatedBy             string
	CreatedAt             time.Time
	StartedAt             *time.Time
	LastActivityAt        *time.Time
	ExpiresAt             *time.Time
	ClosedAt              *time.Time
	ErrorMessage          string
	Runtime               map[string]any

	// ProfileSnapshot is the profile as it was when the session was created.
	ProfileSnapshot json.RawMessage
	// NextSeq is the sequence number the next event gets.
	NextSeq int64
	// PrunedThroughSeq is the highest sequence removed by retention.
	PrunedThroughSeq int64
	// AttachGeneration is incremented whenever a link takes ownership.
	AttachGeneration int64
	// LastAppliedRelaySeq is the last relay frame whose effects are stored.
	LastAppliedRelaySeq int64
	// TranslatorState carries open messages and tool calls across writers.
	TranslatorState json.RawMessage
	// AgentSessionID is the harness's own session identifier.
	AgentSessionID string
	// LinkLostAt is when the session's agent link dropped with nothing yet
	// in its place; nil while a link is held or none is expected.
	LinkLostAt *time.Time
	// ControlTokenHash is the SHA-256, in hex, of the token that lets the
	// session's agent call /mcp. Empty when it has none.
	ControlTokenHash string
	// LastCompletedRunID and LastTerminalSeq describe the latest finished run.
	LastCompletedRunID string
	LastTerminalSeq    int64
	// IdleSince is when the session last became idle.
	IdleSince *time.Time
	// QueuedAt orders admission.
	QueuedAt *time.Time
	// StartingAt is when provisioning began; the startup deadline counts from it.
	StartingAt *time.Time
	// NextDeadlineAt is the earliest moment the reaper has to look at this
	// session; nil when no clock is running.
	NextDeadlineAt *time.Time
	// RunOrdinal numbers runs in creation order.
	RunOrdinal int64
}

// Run is a run row.
type Run struct {
	SessionID   string
	ID          string
	Ordinal     int64
	ParentRunID string
	Status      api.RunStatus
	StartSeq    int64
	Outcome     *agui.RunFinishedOutcome
	Result      json.RawMessage
	Usage       []agui.TokenUsage
	Error       *api.RunError
	CreatedAt   time.Time
	StartedAt   *time.Time
	FinishedAt  *time.Time

	// RequestHash tells an idempotent replay from a conflicting reuse.
	RequestHash string
	// Input is the RunAgentInput echoed in RUN_STARTED, trimmed to the
	// messages this run introduced.
	Input json.RawMessage
	// DeadlineAt is when the run times out; set when it starts.
	DeadlineAt *time.Time
	// CancelRequestedAt is when cancellation was asked for.
	CancelRequestedAt *time.Time
}

// Active reports whether the run is queued or running.
func (r *Run) Active() bool {
	return r.Status == api.RunStatusQueued || r.Status == api.RunStatusRunning
}

// Event is one row of a session's append-only AG-UI log.
type Event struct {
	SessionID string
	Seq       int64
	RunID     string
	Type      agui.EventType
	Payload   json.RawMessage
}

// Message is one row of a session's canonical conversation.
type Message struct {
	// Seq is the sequence number of the event that introduced the message.
	Seq     int64
	RunID   string
	Message agui.Message
}

// MessageRef is what ordering decisions need to know about a message.
type MessageRef struct {
	ID         string
	Role       string
	ToolCallID string   // of a tool message
	CallIDs    []string // tool calls an assistant message holds
}

// RefOf summarises a message.
func RefOf(m agui.Message) MessageRef {
	ref := MessageRef{ID: m.ID, Role: m.Role, ToolCallID: m.ToolCallID}
	for _, c := range m.ToolCalls {
		ref.CallIDs = append(ref.CallIDs, c.ID)
	}
	return ref
}

// Command kinds.
const (
	CommandPrompt = "prompt"
	CommandResume = "resume"
	CommandCancel = "cancel"
)

// Command is work for the replica that holds a session's agent link.
type Command struct {
	ID        string
	SessionID string
	Kind      string
	RunID     string
	Payload   json.RawMessage
	CreatedAt time.Time
}

// Interrupt statuses.
const (
	InterruptPending   = "pending"
	InterruptResolved  = "resolved"
	InterruptCancelled = "cancelled"
)

// Interrupt is a pending or answered interrupt.
type Interrupt struct {
	ID        string
	SessionID string
	RunID     string
	Interrupt agui.Interrupt
	// AgentRequestID identifies the harness request this interrupt stands for.
	AgentRequestID string
	// Options maps answers to what the harness is told.
	Options       json.RawMessage
	Status        string
	CreatedAt     time.Time
	ExpiresAt     *time.Time
	ResolvedAt    *time.Time
	ResolvedByRun string
	ResolvedBy    string
}

// View statuses.
const (
	ViewActive = "active"
	ViewClosed = "closed"
)

// View is a live view of a session's sandbox: its screen or its terminal.
// A session has at most one of each kind, kept across the times its
// sandbox comes and goes.
type View struct {
	ID        string
	SessionID string
	Kind      string
	Status    string
	Metadata  map[string]any
	// Announced is whether the session's event log has shown the view
	// since it last became active.
	Announced bool
	CreatedAt time.Time
}

// Artifact statuses.
const (
	// ArtifactPending is an artifact whose upload has been signed for and
	// not confirmed. It is not shown to clients.
	ArtifactPending = "pending"
	ArtifactReady   = "ready"
)

// Artifact is a file a session produced. Its bytes are in the object store.
type Artifact struct {
	ID        string
	SessionID string
	RunID     string
	Name      string
	MimeType  string
	SizeBytes int64
	SHA256    string
	Status    string
	CreatedAt time.Time
}

// HarnessRecord is one row of harness_catalog: auth status and dynamically
// discovered models for a harness. It holds no credentials.
type HarnessRecord struct {
	Harness           string
	DisplayName       string
	Status            api.HarnessAuthStatus
	AuthMethods       []api.HarnessAuthMethod
	DefaultModel      string
	Models            []api.HarnessModel
	ModelsRefreshedAt *time.Time
	ErrorMessage      string
}

// FleetEvent is one row of the fleet feed. Payload is the complete data
// object, including seq.
type FleetEvent struct {
	Seq       int64
	Type      string
	SessionID string
	Payload   json.RawMessage
}

// IdempotencyRecord remembers what an Idempotency-Key created.
type IdempotencyRecord struct {
	Principal   string
	Path        string
	Key         string
	RequestHash string
	SessionID   string
	RunID       string
	ExpiresAt   time.Time
}

// SessionFilter narrows ListSessions. Zero fields do not filter.
type SessionFilter struct {
	Statuses    []api.SessionStatus
	Profile     string
	ParentID    string
	Depth       *int
	WorkspaceID string
}

// Page is a pagination request. Cursor is opaque and comes from a previous
// page.
type Page struct {
	Limit  int
	Cursor string
}

// Retention says what Prune removes. A zero age keeps that kind for ever.
type Retention struct {
	Now time.Time
	// Events is how long after a session closed its events are kept.
	Events time.Duration
	// Fleet is how long fleet events are kept.
	Fleet time.Duration
	// Sessions is how long after a session closed it is kept at all.
	Sessions time.Duration
}

// Pruned counts what one Prune removed.
type Pruned struct {
	Events, FleetEvents, Sessions, IdempotencyKeys int64
}

// SessionTx is one atomic state change on one session, under its lock.
type SessionTx interface {
	// Session returns the session, or nil when it does not exist yet. The
	// value may be modified; call PutSession to keep the changes.
	Session() *Session
	// PutSession creates or updates the session.
	PutSession(s *Session)

	Run(runID string) (*Run, error)
	PutRun(r *Run)

	// AppendEvent assigns the next sequence number and returns it.
	AppendEvent(runID string, typ agui.EventType, payload json.RawMessage) int64

	// MessageIndex returns the canonical conversation in order, without content.
	MessageIndex() ([]MessageRef, error)
	// InsertMessage adds a message directly after the one with id after, or at
	// the end when after is empty.
	InsertMessage(m Message, after string) error
	// UpdateMessage rewrites a message already in the conversation.
	UpdateMessage(id string, mutate func(*agui.Message)) error
	// Messages returns the conversation, for seeding a fresh agent session.
	Messages() ([]Message, error)

	PutCommand(c Command)
	Commands() ([]Command, error)
	DeleteCommand(id string)

	PutInterrupt(i *Interrupt)
	Interrupts(status string) ([]*Interrupt, error)

	PutView(v *View)
	// Views returns the session's views in any status, oldest first.
	Views() ([]*View, error)
	PutArtifact(a *Artifact)
	// Artifacts returns the session's artifacts in any status, oldest first.
	Artifacts() ([]*Artifact, error)

	// AppendFleet adds a fleet event. build receives the assigned sequence
	// number and returns the complete payload.
	AppendFleet(typ string, build func(seq int64) json.RawMessage)

	Idempotency(principal, path, key string) (*IdempotencyRecord, error)
	PutIdempotency(rec IdempotencyRecord)

	// Parent returns another session and the number of its children that
	// have not ended, and keeps that session locked until the transaction
	// ends, so children of one parent are created one at a time. No
	// transaction on a parent may lock a child.
	Parent(id string) (*Session, int, error)
}

// Topics that wake subscribers. A wake-up means "look again" and nothing more.
const (
	TopicFleet     = "fleet"
	TopicAdmission = "admission"
)

// TopicSessionEvents is woken when events are appended to the session.
func TopicSessionEvents(sessionID string) string { return "e:" + sessionID }

// TopicSessionCommands is woken when a command is queued for the session, or
// its link must look at the session again.
func TopicSessionCommands(sessionID string) string { return "c:" + sessionID }

// Store is the durable state.
type Store interface {
	// WithSession runs fn as one atomic change under the session's lock. fn may
	// run more than once and must have no effects outside the transaction. An
	// error from fn discards the change.
	WithSession(ctx context.Context, sessionID string, fn func(tx SessionTx) error) error
	// WithAdmission runs fn while no other replica admits sessions.
	WithAdmission(ctx context.Context, fn func() error) error

	GetSession(ctx context.Context, sessionID string) (*Session, error)
	// ListSessions returns one page, newest first, with the fleet watermark of
	// the same snapshot and the cursor of the next page, if any.
	ListSessions(ctx context.Context, f SessionFilter, p Page) (items []*Session, fleetSeq int64, next string, err error)
	// CountSessions counts sessions in any of the statuses.
	CountSessions(ctx context.Context, statuses ...api.SessionStatus) (int, error)
	// QueuedSessions returns queued session ids, oldest first.
	QueuedSessions(ctx context.Context, limit int) ([]string, error)
	// DueSessions returns ids of sessions whose NextDeadlineAt has passed.
	DueSessions(ctx context.Context, now time.Time, limit int) ([]string, error)

	GetRun(ctx context.Context, sessionID, runID string) (*Run, error)
	// ListRuns returns one page in creation order.
	ListRuns(ctx context.Context, sessionID string, p Page) (items []*Run, next string, err error)

	// ListMessages returns the conversation; beforeSeq > 0 keeps only messages
	// introduced before that sequence number.
	ListMessages(ctx context.Context, sessionID string, beforeSeq int64) ([]agui.Message, error)

	// ReadEvents returns up to limit events with seq > afterSeq, in order.
	ReadEvents(ctx context.Context, sessionID string, afterSeq int64, limit int) ([]Event, error)

	// ListInterrupts returns pending interrupts, newest first, optionally of
	// one session.
	ListInterrupts(ctx context.Context, sessionID string, p Page) (items []*Interrupt, fleetSeq int64, next string, err error)

	// ListViews returns a session's views in any status, oldest first, or
	// ErrNotFound when the session does not exist.
	ListViews(ctx context.Context, sessionID string) ([]*View, error)
	// GetArtifact returns an artifact in any status.
	GetArtifact(ctx context.Context, sessionID, artifactID string) (*Artifact, error)
	// ListArtifacts returns one page of a session's ready artifacts, newest
	// first, or ErrNotFound when the session does not exist.
	ListArtifacts(ctx context.Context, sessionID string, p Page) (items []*Artifact, next string, err error)

	// ReadFleetEvents returns up to limit fleet events with seq > afterSeq.
	ReadFleetEvents(ctx context.Context, afterSeq int64, limit int) ([]FleetEvent, error)
	// FleetWatermark returns the highest assigned fleet sequence number and
	// the highest one removed by retention.
	FleetWatermark(ctx context.Context) (head, prunedThrough int64, err error)

	// GetHarness returns the catalog record for name, or ErrNotFound.
	GetHarness(ctx context.Context, name string) (*HarnessRecord, error)
	// ListHarnesses returns all catalog records ordered by harness name ascending.
	ListHarnesses(ctx context.Context) ([]*HarnessRecord, error)
	// PutHarness inserts or updates a catalog record.
	PutHarness(ctx context.Context, h *HarnessRecord) error
	// DeleteHarness removes a catalog record, or returns ErrNotFound.
	DeleteHarness(ctx context.Context, name string) error

	// Prune applies the retention policy. Pruned events advance their
	// session's PrunedThroughSeq, and pruned fleet events the fleet's.
	Prune(ctx context.Context, r Retention) (Pruned, error)

	// Subscribe returns a channel that receives a value after topic is woken.
	// Wake-ups coalesce. cancel releases the subscription.
	Subscribe(topic string) (wake <-chan struct{}, cancel func())
	// Wake wakes a topic's subscribers on every replica.
	Wake(topic string)

	Close()
}
