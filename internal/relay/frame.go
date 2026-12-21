package relay

import (
	"encoding/json"
	"time"
)

// AttachPath is where relays attach, on the orchestrator's internal port.
const AttachPath = "/internal/acp/attach"

// Frame is the envelope around each message between a relay and the
// orchestrator. One frame carries one of its members.
type Frame struct {
	// Seq numbers what the relay sends: harness output and results.
	Seq int64 `json:"seq,omitempty"`
	// Payload is one ACP message, untouched.
	Payload json.RawMessage `json:"payload,omitempty"`
	// Result is a structured result handed in through submit_result.
	Result json.RawMessage `json:"result,omitempty"`
	// Ack, from the orchestrator, is the highest Seq it has taken.
	Ack *int64 `json:"ack,omitempty"`
	// Start, from the orchestrator, tells the runner to prepare the
	// workspace and start the harness.
	Start *Start `json:"start,omitempty"`
	// LastAckedSeq is sent by both sides on attach: where to resume.
	LastAckedSeq *int64 `json:"lastAckedSeq,omitempty"`
}

// Start describes the workspace a session works in. All of it is empty for
// a session with no repository.
type Start struct {
	Repository string `json:"repository,omitempty"`
	Ref        string `json:"ref,omitempty"`
	Branch     string `json:"branch,omitempty"`
}

const (
	// MaxFrame bounds one frame.
	MaxFrame = 64 << 20
	// PingEvery is how often the orchestrator pings a relay; silence for
	// DeadAfter means the peer is gone.
	PingEvery = 15 * time.Second
	DeadAfter = 45 * time.Second
	// WriteWait bounds one write.
	WriteWait = 30 * time.Second
)
