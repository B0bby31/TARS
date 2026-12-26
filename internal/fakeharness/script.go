// Package fakeharness is a scripted Agent Client Protocol agent used in place
// of a real harness in tests. It is strict about what it receives and can
// misbehave on request.
//
// A turn is driven by a Script embedded in the prompt text. A prompt without
// one is answered with an echo.
package fakeharness

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
)

// ScriptMarker introduces an embedded script: the marker followed by the
// script as unpadded base64url JSON, ending at the first whitespace.
const ScriptMarker = "fake-harness-script:"

// ResultServer is the MCP server name under which the orchestrator offers the
// submit_result tool.
const ResultServer = "tars-result"

// Script is what the agent does in one prompt turn.
type Script struct {
	Steps []Step `json:"steps"`
}

// Step is one action. Exactly one member is normally set.
type Step struct {
	// Say sends an agent message, split into Chunks pieces (default 1).
	Say    string `json:"say,omitempty"`
	Chunks int    `json:"chunks,omitempty"`
	// MessageID is sent on the chunks of Say or Think when set.
	MessageID string `json:"messageId,omitempty"`
	// Think sends an agent thought.
	Think string `json:"think,omitempty"`
	// Tool reports a tool call the agent made by itself.
	Tool *ToolStep `json:"tool,omitempty"`
	// CallTool calls a real MCP tool from the session's servers and reports it.
	CallTool *MCPCall `json:"callTool,omitempty"`
	// Result hands in a structured result through submit_result.
	Result json.RawMessage `json:"result,omitempty"`
	// Plan sends a plan.
	Plan []PlanEntry `json:"plan,omitempty"`
	// Permission asks the client for permission and branches on the answer.
	Permission *PermissionStep `json:"permission,omitempty"`
	// Usage reports cumulative token usage.
	Usage *Usage `json:"usage,omitempty"`
	// Recall says what the harness remembers: how many turns came before
	// this one, what it answered in them, and how many blocks this
	// prompt has.
	Recall bool `json:"recall,omitempty"`
	// SleepMs waits; a cancel ends the wait.
	SleepMs int `json:"sleepMs,omitempty"`
	// Hang waits until cancelled.
	Hang bool `json:"hang,omitempty"`
	// IgnoreCancel makes the rest of the turn deaf to session/cancel.
	IgnoreCancel bool `json:"ignoreCancel,omitempty"`
	// Crash exits the process at once, without closing anything.
	Crash bool `json:"crash,omitempty"`
	// Burst sends Count message chunks of Size bytes as fast as possible.
	Burst *Burst `json:"burst,omitempty"`
	// Stop ends the turn with this stop reason instead of end_turn.
	Stop string `json:"stop,omitempty"`
	// Fail ends the turn with a JSON-RPC error.
	Fail *RPCError `json:"fail,omitempty"`
}

// ToolStep describes a self-reported tool call. A step for a call reported
// before, left Open, goes on with it and sends Input as the call's input.
type ToolStep struct {
	ID     string          `json:"id"`
	Title  string          `json:"title"`
	Name   string          `json:"name,omitempty"`
	Kind   string          `json:"kind,omitempty"`
	Input  json.RawMessage `json:"input,omitempty"`
	Output string          `json:"output,omitempty"`
	// Status is the final status: completed (default) or failed.
	Status string `json:"status,omitempty"`
	// Open leaves the call in_progress, for tests that interrupt it.
	Open bool `json:"open,omitempty"`
}

// MCPCall names a tool on one of the session's MCP servers.
type MCPCall struct {
	ID     string          `json:"id,omitempty"`
	Server string          `json:"server"`
	Tool   string          `json:"tool"`
	Args   json.RawMessage `json:"args,omitempty"`
}

// PlanEntry is one line of a plan.
type PlanEntry struct {
	Content  string `json:"content"`
	Priority string `json:"priority"`
	Status   string `json:"status"`
}

// PermissionStep asks for permission.
type PermissionStep struct {
	ToolCallID string             `json:"toolCallId"`
	Title      string             `json:"title"`
	Kind       string             `json:"kind,omitempty"`
	Input      json.RawMessage    `json:"input,omitempty"`
	Options    []PermissionOption `json:"options,omitempty"`
	// Meanwhile runs after the request is sent and before it is answered.
	Meanwhile []Step `json:"meanwhile,omitempty"`
	// OnAllow and OnReject run after the answer.
	OnAllow  []Step `json:"onAllow,omitempty"`
	OnReject []Step `json:"onReject,omitempty"`
}

// PermissionOption is an ACP permission option.
type PermissionOption struct {
	OptionID string `json:"optionId"`
	Name     string `json:"name"`
	Kind     string `json:"kind"`
}

// Usage is cumulative token usage for the session.
type Usage struct {
	Model        string `json:"model,omitempty"`
	InputTokens  int64  `json:"inputTokens"`
	OutputTokens int64  `json:"outputTokens"`
}

// Burst is a flood of output.
type Burst struct {
	Count int `json:"count"`
	Size  int `json:"size"`
}

// RPCError is a JSON-RPC error object.
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *RPCError) Error() string { return fmt.Sprintf("%s (%d)", e.Message, e.Code) }

// DefaultPermissionOptions are offered when a PermissionStep names none.
var DefaultPermissionOptions = []PermissionOption{
	{OptionID: "allow", Name: "Allow", Kind: "allow_once"},
	{OptionID: "reject", Name: "Reject", Kind: "reject_once"},
}

// Encode renders the script as a token to place in a prompt.
func (s Script) Encode() string {
	raw, _ := json.Marshal(s)
	return ScriptMarker + base64.RawURLEncoding.EncodeToString(raw)
}

// Prompt returns a prompt carrying the script after some readable text.
func (s Script) Prompt(text string) string {
	if text == "" {
		return s.Encode()
	}
	return text + " " + s.Encode()
}

// Extract finds a script in prompt text. found is false when there is none.
func Extract(text string) (script Script, found bool, err error) {
	i := strings.Index(text, ScriptMarker)
	if i < 0 {
		return Script{}, false, nil
	}
	token := text[i+len(ScriptMarker):]
	if end := strings.IndexAny(token, " \t\r\n"); end >= 0 {
		token = token[:end]
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return Script{}, true, fmt.Errorf("script is not base64url: %w", err)
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&script); err != nil {
		return Script{}, true, fmt.Errorf("script is not valid: %w", err)
	}
	return script, true, nil
}

// Echo is the script run for a prompt that carries none.
func Echo(prompt string) Script {
	return Script{Steps: []Step{{Say: "echo: " + prompt}}}
}
