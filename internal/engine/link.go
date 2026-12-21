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
	// Signals delivers what the agent does, in order. A signal with Err set
	// is the last one.
	Signals() <-chan Signal
	// Close drops the link.
	Close()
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
	// End is set when the turn is over.
	End *TurnEnd
	// Err is set when the link has failed.
	Err error
}

// TurnEnd is how a turn ended.
type TurnEnd struct {
	// Cancelled is set when the agent stopped because it was asked to.
	Cancelled bool
	// Err is set when the turn failed.
	Err *api.RunError
}
