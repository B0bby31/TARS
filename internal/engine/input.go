package engine

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// Request is a validated POST /v1/sessions body.
type Request struct {
	Input   agui.RunAgentInput
	Options api.SessionOptions
	// Hash identifies the body, whatever its key order or spacing.
	Hash string
	// Parent is the session submitting this for one of its children. It is
	// never taken from a request body.
	Parent string
}

var threadIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

var messageRoles = map[string]bool{
	"developer": true, "system": true, "assistant": true, "user": true, "tool": true, "activity": true, "reasoning": true,
}

// typeError turns a decoding failure into a 422 naming the field.
func typeError(err error) *Error {
	var te *json.UnmarshalTypeError
	if errors.As(err, &te) && te.Field != "" {
		return invalid("%s has the wrong type: expected %s", te.Field, te.Type)
	}
	return invalid("the request body is not a valid RunAgentInput: %v", err)
}

// ParseRequest validates a RunAgentInput. As AG-UI requires, only malformed
// known members are rejected; unknown ones are dropped.
func ParseRequest(body []byte) (*Request, error) {
	var members map[string]json.RawMessage
	if err := json.Unmarshal(body, &members); err != nil {
		var te *json.UnmarshalTypeError
		if errors.As(err, &te) {
			return nil, invalid("the request body must be a JSON object")
		}
		return nil, Errorf(http.StatusBadRequest, api.CodeInvalidInput, "the request body is not valid JSON: %v", err)
	}
	if members == nil {
		return nil, invalid("the request body must be a JSON object")
	}
	req := &Request{}
	if err := json.Unmarshal(body, &req.Input); err != nil {
		return nil, typeError(err)
	}
	in := &req.Input
	if !threadIDPattern.MatchString(in.ThreadID) {
		return nil, invalid("threadId must match %s", threadIDPattern)
	}
	if in.RunID == "" || len(in.RunID) > 256 {
		return nil, invalid("runId must be a string of 1 to 256 characters")
	}
	if v := in.ProtocolVersion; v != "" && v != "1" && !strings.HasPrefix(v, "1.") {
		return nil, invalid("protocolVersion %q is not supported; this backend speaks AG-UI 1.0", v)
	}
	if raw, ok := members["messages"]; !ok || isNull(raw) {
		return nil, invalid("messages is required")
	}
	// AG-UI 1.0 lets these be left out, and none of them be null.
	for _, name := range []string{"state", "tools", "context", "resume"} {
		if raw, ok := members[name]; ok && isNull(raw) {
			return nil, invalid("%s must not be null", name)
		}
	}

	// Activity messages are never part of the conversation.
	kept := make([]agui.Message, 0, len(in.Messages))
	seen := map[string]bool{}
	for i, m := range in.Messages {
		switch {
		case m.ID == "":
			return nil, invalid("messages[%d].id is required", i)
		case !messageRoles[m.Role]:
			return nil, invalid("messages[%d].role %q is not an AG-UI role", i, m.Role)
		case seen[m.ID]:
			return nil, invalid("messages[%d].id %q is used twice", i, m.ID)
		case m.Role == "tool" && m.ToolCallID == "":
			return nil, invalid("messages[%d].toolCallId is required for a tool message", i)
		}
		seen[m.ID] = true
		content := bytes.TrimSpace(m.Content)
		given := len(content) > 0 && !isNull(content)
		if m.Role == "activity" {
			switch {
			case m.ActivityType == "":
				return nil, invalid("messages[%d].activityType is required for an activity message", i)
			case !given || content[0] != '{':
				return nil, invalid("messages[%d].content must be an object for an activity message", i)
			}
			continue
		}
		switch {
		case !given:
			// Only an assistant may have said nothing.
			if m.Role != "assistant" {
				return nil, invalid("messages[%d].content is required", i)
			}
		case content[0] == '"':
		case content[0] == '[' && (m.Role == "user" || m.Role == "tool"):
			// What a person sends and what a tool returns may come in parts.
			parts, err := normalizeParts(content)
			if err != nil {
				return nil, invalid("messages[%d].content%s", i, err)
			}
			m.Content = parts
		default:
			return nil, invalid("messages[%d].content has the wrong type", i)
		}
		kept = append(kept, m)
	}
	in.Messages = kept

	seenInterrupts := map[string]bool{}
	for i, r := range in.Resume {
		switch {
		case r.InterruptID == "":
			return nil, invalid("resume[%d].interruptId is required", i)
		case r.Status != "resolved" && r.Status != "cancelled":
			return nil, invalid("resume[%d].status must be \"resolved\" or \"cancelled\"", i)
		case seenInterrupts[r.InterruptID]:
			return nil, invalid("resume[%d].interruptId %q is used twice", i, r.InterruptID)
		}
		seenInterrupts[r.InterruptID] = true
	}

	if raw, ok := members["forwardedProps"]; ok {
		if isNull(raw) {
			return nil, invalid("forwardedProps must not be null")
		}
		var props map[string]json.RawMessage
		if json.Unmarshal(raw, &props) == nil {
			if session, ok := props["session"]; ok && !isNull(session) {
				if err := json.Unmarshal(session, &req.Options); err != nil {
					return nil, invalid("forwardedProps.session is not valid: %v", err)
				}
			}
		}
	}
	if l := req.Options.Lifecycle; l != nil && l.OnIdle != "" && l.OnIdle != api.OnIdleClose && l.OnIdle != api.OnIdleHibernate {
		return nil, invalid("forwardedProps.session.lifecycle.onIdle must be \"close\" or \"hibernate\"")
	}
	if w := req.Options.Workspace; w != nil && w.WorkspaceID == "" {
		return nil, invalid("forwardedProps.session.workspace.workspaceId is required")
	}

	var canonical any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&canonical); err != nil {
		return nil, invalid("the request body is not valid JSON: %v", err)
	}
	sorted, _ := json.Marshal(canonical)
	sum := sha256.Sum256(sorted)
	req.Hash = hex.EncodeToString(sum[:])
	return req, nil
}

// partSources are the PartSource variants, with for each member whether it
// is required.
var partSources = map[string]map[string]bool{
	"data": {"value": true, "mimeType": true},
	"url":  {"value": true, "mimeType": false},
	"file": {"value": true, "provider": false, "mimeType": false},
}

// normalizeParts checks an array content against the ContentPart variants
// of AG-UI 1.0 and returns it with nothing but their members. A malformed
// member of a known variant is an error, which continues the member's name.
// A part of a type this version does not define, or with a source of one,
// is left out like any other member that is not recognized: a newer client
// is tolerated, not refused.
func normalizeParts(content []byte) (json.RawMessage, error) {
	var parts []json.RawMessage
	if err := json.Unmarshal(content, &parts); err != nil {
		return nil, errors.New(" has the wrong type")
	}
	kept := make([]json.RawMessage, 0, len(parts))
	for n, raw := range parts {
		var in map[string]json.RawMessage
		if raw = bytes.TrimSpace(raw); len(raw) == 0 || raw[0] != '{' || json.Unmarshal(raw, &in) != nil {
			return nil, fmt.Errorf("[%d] must be a content part object", n)
		}
		kind, ok, err := stringMember(in, "type")
		switch {
		case err != nil:
			return nil, fmt.Errorf("[%d].type must be a string", n)
		case !ok || kind == "":
			return nil, fmt.Errorf("[%d].type is required", n)
		}
		media := kind == "image" || kind == "audio" || kind == "video" || kind == "document"
		if kind != "text" && !media {
			continue
		}
		// Written by hand, in one order, with what the variant defines.
		members := []string{`"type":` + quote(kind)}
		if id, ok, err := stringMember(in, "id"); err != nil {
			return nil, fmt.Errorf("[%d].id must be a string", n)
		} else if ok {
			members = append(members, `"id":`+quote(id))
		}
		if media {
			source, known, err := normalizeSource(in["source"])
			if err != nil {
				return nil, fmt.Errorf("[%d].source%w", n, err)
			} else if !known {
				continue
			}
			members = append(members, `"source":`+string(source))
		} else {
			text, ok, err := stringMember(in, "text")
			switch {
			case err != nil:
				return nil, fmt.Errorf("[%d].text must be a string", n)
			case !ok:
				return nil, fmt.Errorf("[%d].text is required", n)
			}
			members = append(members, `"text":`+quote(text))
		}
		if meta, ok := in["metadata"]; ok {
			if isNull(meta) {
				return nil, fmt.Errorf("[%d].metadata must not be null", n)
			}
			members = append(members, `"metadata":`+string(meta))
		}
		kept = append(kept, json.RawMessage("{"+strings.Join(members, ",")+"}"))
	}
	return json.Marshal(kept)
}

// normalizeSource does for a media part's source what normalizeParts does
// for the part. It reports whether the source is of a type known here.
func normalizeSource(raw json.RawMessage) (json.RawMessage, bool, error) {
	var in map[string]json.RawMessage
	raw = bytes.TrimSpace(raw)
	switch {
	case len(raw) == 0:
		return nil, false, errors.New(" is required")
	case raw[0] != '{' || json.Unmarshal(raw, &in) != nil:
		return nil, false, errors.New(" must be an object")
	}
	kind, ok, err := stringMember(in, "type")
	switch {
	case err != nil:
		return nil, false, errors.New(".type must be a string")
	case !ok || kind == "":
		return nil, false, errors.New(".type is required")
	}
	variant, known := partSources[kind]
	if !known {
		return nil, false, nil
	}
	members := []string{`"type":` + quote(kind)}
	for _, name := range []string{"value", "provider", "mimeType"} {
		required, defined := variant[name]
		if !defined {
			continue
		}
		v, ok, err := stringMember(in, name)
		switch {
		case err != nil:
			return nil, false, fmt.Errorf(".%s must be a string", name)
		case !ok && required:
			return nil, false, fmt.Errorf(".%s is required", name)
		case ok:
			members = append(members, quote(name)+":"+quote(v))
		}
	}
	return json.RawMessage("{" + strings.Join(members, ",") + "}"), true, nil
}

// stringMember reads a member that must be a string when it is there.
func stringMember(obj map[string]json.RawMessage, name string) (value string, ok bool, err error) {
	raw, ok := obj[name]
	if !ok {
		return "", false, nil
	}
	if raw = bytes.TrimSpace(raw); len(raw) == 0 || raw[0] != '"' {
		return "", false, errors.New("not a string")
	}
	return value, true, json.Unmarshal(raw, &value)
}

func quote(s string) string {
	out, _ := json.Marshal(s)
	return string(out)
}

func isNull(raw json.RawMessage) bool { return string(bytes.TrimSpace(raw)) == "null" }

// resolveLifecycle applies the profile's defaults and limits to the options.
func resolveLifecycle(limits api.ProfileLimits, o *api.SessionOptionsLifecycle) (api.Lifecycle, *Error) {
	l := api.Lifecycle{
		RunTimeoutSeconds:  limits.DefaultRunTimeoutSeconds,
		IdleTTLSeconds:     limits.DefaultIdleTTLSeconds,
		MaxLifetimeSeconds: limits.MaxLifetimeSeconds,
		OnIdle:             api.OnIdleClose,
	}
	if o == nil {
		return l, nil
	}
	if v := o.RunTimeoutSeconds; v != nil {
		if *v < 1 || *v > limits.MaxRunTimeoutSeconds {
			return l, invalid("lifecycle.runTimeoutSeconds must be between 1 and %d for this profile", limits.MaxRunTimeoutSeconds)
		}
		l.RunTimeoutSeconds = *v
	}
	if v := o.IdleTTLSeconds; v != nil {
		if *v < 0 || *v > limits.MaxIdleTTLSeconds {
			return l, invalid("lifecycle.idleTtlSeconds must be between 0 and %d for this profile", limits.MaxIdleTTLSeconds)
		}
		l.IdleTTLSeconds = *v
	}
	if v := o.MaxLifetimeSeconds; v != nil {
		if *v < 1 {
			return l, invalid("lifecycle.maxLifetimeSeconds must be at least 1")
		}
		// The profile's limit caps the request rather than refusing it.
		l.MaxLifetimeSeconds = min(*v, limits.MaxLifetimeSeconds)
	}
	if o.OnIdle != "" {
		l.OnIdle = o.OnIdle
	}
	return l, nil
}
