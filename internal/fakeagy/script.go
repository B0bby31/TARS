// Package fakeagy implements a deterministic stand-in for the agy CLI used by
// end-to-end tests.
//
// The fake is installed as /usr/local/bin/agy in the agy-brain "e2e" image
// target, so everything around the model stays real: the orchestrator builds
// the Job and task-cfg ConfigMap, tars-brain-runner seeds $HOME and execs
// "agy", and the fake talks to the Hands sandbox over Streamable HTTP MCP via
// sandbox-router using the seeded mcp_config.json.
//
// Instead of reasoning over the prompt, the fake executes a Script that tests
// embed anywhere in the task prompt with Script.Prompt. The orchestrator wraps
// the user's prompt in a longer instruction, so the script travels as a single
// marker token that survives that wrapping.
package fakeagy

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"
)

// ScriptMarker prefixes the base64url-encoded Script inside a task prompt.
const ScriptMarker = "fake-agy-script:"

// scriptTokenRE captures the base64url token after the marker. The token ends at
// the first character outside the base64url alphabet, because the orchestrator
// wraps the prompt and may follow it with punctuation (e.g. "..., 4) validate").
var scriptTokenRE = regexp.MustCompile(regexp.QuoteMeta(ScriptMarker) + `([A-Za-z0-9_-]*)(.?)`)

// ErrNoScript is returned by ExtractScript when the prompt carries no script marker.
var ErrNoScript = errors.New("prompt does not contain a " + ScriptMarker + " token")

// Op names a single scripted action.
type Op string

const (
	// OpLog writes Text plus a newline to stdout.
	OpLog Op = "log"
	// OpRaw writes the bytes decoded from Base64 to stdout verbatim
	// (for NUL bytes, invalid UTF-8, carriage returns, and similar).
	OpRaw Op = "raw"
	// OpSleep waits for Duration, returning early on cancellation.
	OpSleep Op = "sleep"
	// OpCall calls Tool on the MCP server named Server with Args.
	OpCall Op = "call"
	// OpListTools lists the tools on Server and asserts ExpectTools are present.
	OpListTools Op = "list_tools"
)

// DefaultServer is the MCP server name the orchestrator writes into mcp_config.json.
const DefaultServer = "sandbox"

// Script is the program the fake executes in place of a model turn.
type Script struct {
	// Steps run in order; the first failing step aborts the run with exit code 1.
	Steps []Step `json:"steps,omitempty"`
	// Result, when set, must be a JSON object. It is written to stdout as a single
	// compact JSON line after all steps succeed. The orchestrator only extracts
	// result_json when the whole log is one JSON object, so scripts that need it
	// should not print anything else.
	Result json.RawMessage `json:"result,omitempty"`
	// ExitCode is returned after all steps succeed.
	ExitCode int `json:"exit_code,omitempty"`
}

// Step is one scripted action. Which fields apply depends on Op.
type Step struct {
	Op Op `json:"op"`

	// OpLog
	Text string `json:"text,omitempty"`
	// OpRaw
	Base64 string `json:"base64,omitempty"`
	// OpSleep, as a time.ParseDuration string.
	Duration string `json:"duration,omitempty"`

	// OpCall and OpListTools. Server defaults to DefaultServer.
	Server string `json:"server,omitempty"`
	// OpCall
	Tool string         `json:"tool,omitempty"`
	Args map[string]any `json:"args,omitempty"`
	// ExpectError makes the step succeed only if the server reports an error:
	// a tool error result (isError) or a JSON-RPC error. Transport failures
	// (router 5xx, dropped connections) always fail the step.
	ExpectError bool `json:"expect_error,omitempty"`
	// ExpectContains must appear in the tool's text output (or error message).
	ExpectContains string `json:"expect_contains,omitempty"`
	// Print writes the tool's text output (OpCall) or tool names (OpListTools) to stdout.
	Print bool `json:"print,omitempty"`
	// OpListTools
	ExpectTools []string `json:"expect_tools,omitempty"`
}

// Log returns an OpLog step.
func Log(text string) Step { return Step{Op: OpLog, Text: text} }

// Raw returns an OpRaw step writing b verbatim.
func Raw(b []byte) Step { return Step{Op: OpRaw, Base64: base64.StdEncoding.EncodeToString(b)} }

// Sleep returns an OpSleep step.
func Sleep(d time.Duration) Step { return Step{Op: OpSleep, Duration: d.String()} }

// Call returns an OpCall step against DefaultServer.
func Call(tool string, args map[string]any) Step {
	return Step{Op: OpCall, Tool: tool, Args: args}
}

// ListTools returns an OpListTools step asserting that expect are exposed.
func ListTools(expect ...string) Step { return Step{Op: OpListTools, ExpectTools: expect} }

// Validate checks that every step is well-formed before anything runs.
func (s Script) Validate() error {
	for i, st := range s.Steps {
		if err := st.validate(); err != nil {
			return fmt.Errorf("steps[%d] (%s): %w", i, st.Op, err)
		}
	}
	if len(s.Result) > 0 {
		var obj map[string]any
		if err := json.Unmarshal(s.Result, &obj); err != nil || obj == nil {
			return errors.New("result must be a JSON object")
		}
	}
	if s.ExitCode < 0 || s.ExitCode > 255 {
		return fmt.Errorf("exit_code %d out of range 0-255", s.ExitCode)
	}
	return nil
}

func (st Step) validate() error {
	switch st.Op {
	case OpLog:
		return nil
	case OpRaw:
		if _, err := base64.StdEncoding.DecodeString(st.Base64); err != nil {
			return fmt.Errorf("invalid base64: %w", err)
		}
		return nil
	case OpSleep:
		d, err := time.ParseDuration(st.Duration)
		if err != nil {
			return fmt.Errorf("invalid duration: %w", err)
		}
		if d < 0 {
			return fmt.Errorf("duration %s must not be negative", d)
		}
		return nil
	case OpCall:
		if st.Tool == "" {
			return errors.New("tool must be set")
		}
		return nil
	case OpListTools:
		return nil
	case "":
		return errors.New("op must be set")
	default:
		return fmt.Errorf("unknown op %q", st.Op)
	}
}

// Prompt encodes the script as a marker token to embed in a task prompt.
func (s Script) Prompt() string {
	raw, err := json.Marshal(s)
	if err != nil {
		// Script only holds JSON-safe values; Args values come from callers and
		// must be marshalable, so treat failure as a programming error.
		panic(fmt.Sprintf("fakeagy: marshal script: %v", err))
	}
	return ScriptMarker + base64.RawURLEncoding.EncodeToString(raw)
}

// ExtractScript finds, decodes, and validates the script embedded in prompt.
// It returns ErrNoScript only when the marker is absent; a marker with an
// empty or malformed token is an error, never a silent fallback.
func ExtractScript(prompt string) (Script, error) {
	m := scriptTokenRE.FindStringSubmatch(prompt)
	if m == nil {
		return Script{}, ErrNoScript
	}
	token, next := m[1], m[2]
	if token == "" {
		return Script{}, fmt.Errorf("empty or malformed %s token", ScriptMarker)
	}
	if next == "+" || next == "/" || next == "=" {
		return Script{}, fmt.Errorf("%s token uses standard base64 (%q); use base64url without padding (Script.Prompt)", ScriptMarker, next)
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return Script{}, fmt.Errorf("decode script token: %w", err)
	}
	var s Script
	if err := json.Unmarshal(raw, &s); err != nil {
		return Script{}, fmt.Errorf("parse script JSON: %w", err)
	}
	if err := s.Validate(); err != nil {
		return Script{}, fmt.Errorf("invalid script: %w", err)
	}
	return s, nil
}
