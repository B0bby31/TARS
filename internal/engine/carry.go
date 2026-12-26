package engine

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/b0bby31/tars/internal/bridge"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
)

// carry is what a session's worker knows that the event log does not say:
// enough for the worker of another replica to go on from the same point.
// It is stored on the session row in every transaction of the worker,
// together with the sequence number of the last agent message it reflects.
type carry struct {
	// Open is what the run's events have left open.
	Open bridge.Open `json:"open"`
	// Link is the agent link's own state; see Checkpoint.
	Link json.RawMessage `json:"link,omitempty"`
	// Usage is what the turn has used; Reported, what earlier runs of the
	// turn accounted for.
	Usage    []agui.TokenUsage `json:"usage,omitempty"`
	Reported []agui.TokenUsage `json:"reported,omitempty"`
	// Result is the structured result handed in during the turn.
	Result json.RawMessage `json:"result,omitempty"`
	// Asks are the questions of the open run that have not ended it yet.
	Asks []Ask `json:"asks,omitempty"`
	// Suspended and the held members describe a turn waiting for answers.
	Suspended  bool         `json:"suspended,omitempty"`
	HeldEvents []agui.Event `json:"heldEvents,omitempty"`
	HeldAsks   []Ask        `json:"heldAsks,omitempty"`
	HeldEnd    *TurnEnd     `json:"heldEnd,omitempty"`
	// Draining is set while the agent finishes a turn whose run has ended.
	Draining bool `json:"draining,omitempty"`
	// Rehydrate is the link state of the agent a hibernated session had,
	// kept for the agent it wakes with. Nothing else is set beside it.
	Rehydrate json.RawMessage `json:"rehydrate,omitempty"`
	// Unsuspended is set, beside Rehydrate, until the runtime has taken
	// the compute away: when that was last asked for.
	Unsuspended *time.Time `json:"unsuspended,omitempty"`
	// Start is set from admission until the session's agent attaches: the
	// replica that is starting the session.
	Start *startClaim `json:"start,omitempty"`
}

// startClaim says which replica is starting a session, and when it last
// said so. A claim with no owner was given up and is anyone's to take.
type startClaim struct {
	Owner string    `json:"owner,omitempty"`
	At    time.Time `json:"at"`
}

func loadCarry(s *store.Session) (carry, error) {
	var c carry
	if len(s.TranslatorState) == 0 {
		return c, nil
	}
	return c, json.Unmarshal(s.TranslatorState, &c)
}

func saveCarry(s *store.Session, c carry) error {
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	s.TranslatorState = raw
	return nil
}

// errStale means a link was resumed from a checkpoint the session has
// moved past; attaching again reads the new one.
var errStale = errors.New("engine: the link's checkpoint is no longer the session's")

// Checkpoint returns where the session's agent link stood when its worker
// last stored anything. Its State is empty if the session never had one.
func (e *Engine) Checkpoint(ctx context.Context, sessionID string) (Checkpoint, error) {
	s, err := e.store.GetSession(ctx, sessionID)
	if errors.Is(err, store.ErrNotFound) {
		return Checkpoint{}, NotFound("session", sessionID)
	}
	if err != nil {
		return Checkpoint{}, err
	}
	c, err := loadCarry(s)
	if err != nil {
		return Checkpoint{}, err
	}
	return Checkpoint{Seq: s.LastAppliedRelaySeq, State: c.Link}, nil
}

// AgentLost fails a session whose agent turns out to be gone for good.
func (e *Engine) AgentLost(sessionID string, cause error) {
	err := e.update(e.ctx, sessionID, func(t *txn) error {
		if t.s == nil || !store.HoldsCompute(t.s.Status) {
			return nil
		}
		return t.failSession(RunErrorAgentLost, "The agent was lost: "+cause.Error())
	})
	if err != nil && e.ctx.Err() == nil {
		e.log.Error("fail session", "session", sessionID, "error", err)
	}
}
