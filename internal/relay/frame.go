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
	// V is the envelope version, sent by the relay when it attaches.
	// Sandboxes outlive orchestrator releases, so it changes on its own.
	V int `json:"v,omitempty"`
	// Started, with the relay's LastAckedSeq, says its harness is already
	// running: the relay is coming back, not starting.
	Started bool `json:"started,omitempty"`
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
	// LastAckedSeq is sent by both sides on attach. The relay's opens the
	// connection. The orchestrator's is the highest Seq whose effects it
	// has stored: the relay sends everything after it.
	LastAckedSeq *int64 `json:"lastAckedSeq,omitempty"`
}

// Start describes the workspace and harness a session runs with. Repository
// fields are empty for a session with no repository.
type Start struct {
	Repository string `json:"repository,omitempty"`
	Ref        string `json:"ref,omitempty"`
	Branch     string `json:"branch,omitempty"`
	Harness    string `json:"harness,omitempty"`
	Model      string `json:"model,omitempty"`
}

// Version is the envelope version this code speaks.
const Version = 1

// Close codes with which the orchestrator says what a relay is to do next.
// Any other end of the connection means: attach again.
const (
	// CloseEnded: the session is over. The relay stops its harness.
	CloseEnded = 1000
	// CloseRefused: the orchestrator will not have this relay.
	CloseRefused = 1011
	// CloseRetry: the orchestrator is going away or cannot serve now.
	CloseRetry = 1012
)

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
