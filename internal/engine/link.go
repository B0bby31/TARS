package engine

import (
	"context"
	"encoding/json"

	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// Link is a session's connection to its agent, already speaking AG-UI. The
// replica that holds it runs the session's worker.
type Link interface {
	// StartTurn hands the agent what a run introduces.
	StartTurn(ctx context.Context, turn Turn) error
	// Cancel asks the agent to stop the turn in flight.
	Cancel(ctx context.Context) error
	// Answer replies to a question the agent asked with Signal.Ask.
	Answer(ctx context.Context, requestID string, answer Answer) error
	// Signals delivers what the agent does, in order. A signal with Err set
	// is the last one.
	Signals() <-chan Signal
	// Checkpoint is where the link stands before its first signal.
	Checkpoint() Checkpoint
	// Ack says that the effects of every signal up to seq are stored, so
	// the agent's side need not keep what led to them.
	Ack(seq int64)
	// Close drops the link for good.
	Close()
	// Detach drops the link and lets the agent attach again, to this
	// replica or another.
	Detach()
}

// Checkpoint is a point from which another link to the same agent can go
// on: everything up to Seq has been turned into signals, and State is what
// the link knew then. A link that cannot be resumed has neither.
type Checkpoint struct {
	Seq   int64
	State json.RawMessage
	// Resumed says the link continues an earlier one from a checkpoint,
	// rather than having set the agent up.
	Resumed bool
}

// Turn is the part of a run the agent has not seen.
type Turn struct {
	RunID    string
	Messages []agui.Message
	Input    agui.RunAgentInput
}

// Signal is one thing the agent did.
type Signal struct {
	// Events are AG-UI events without timestamps.
	Events []agui.Event
	// Usage replaces what the turn has used so far.
	Usage []agui.TokenUsage
	// Result is a structured result handed in by the agent.
	Result json.RawMessage
	// Ask is set when the agent waits for an answer before going on. Its
	// turn stays in flight.
	Ask *Ask
	// End is set when the turn is over.
	End *TurnEnd
	// Err is set when the link has failed.
	Err error
	// Dropped, with Err, says only the connection is gone: the agent may
	// attach again and go on from the last checkpoint.
	Dropped bool
	// Seq and State are the link's checkpoint after this signal; see
	// Checkpoint. Seq is 0 for a link that cannot be resumed.
	Seq   int64
	State json.RawMessage
}

// TurnEnd is how a turn ended.
type TurnEnd struct {
	// Cancelled is set when the agent stopped because it was asked to.
	Cancelled bool
	// Err is set when the turn failed.
	Err *api.RunError
}

// Ask is a question the agent put to a human.
type Ask struct {
	// RequestID names the question to the agent; Answer repeats it.
	RequestID string
	// Interrupt describes the question. Its id and expiry are the engine's.
	Interrupt agui.Interrupt
}

// Answer is the reply to an Ask.
type Answer struct {
	// Refused says nobody can be asked: the agent gets its own way of
	// saying no, where it offers one.
	Refused bool
	// Cancelled abandons the question.
	Cancelled bool
	// Payload matches the interrupt's responseSchema.
	Payload json.RawMessage
}
