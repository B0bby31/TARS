package bridge

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/ids"
	"github.com/b0bby31/tars/pkg/agui"
)

// Translator turns the session updates of one ACP prompt turn into AG-UI
// events. It keeps the events well ordered: text and reasoning are closed
// before something of another kind begins, and a tool call is published
// whole, its start with its arguments, once those are final. A run can end
// while its turn goes on, and must not be left with a call whose arguments
// only a later run could bring.
type Translator struct {
	// NewID makes message ids; nil means ids.New.
	NewID func(prefix string) string

	text       string // the AG-UI id of the open text message
	textKey    string // the harness's id for it, when it gave one
	reasoning  string
	thoughtKey string
	tools      map[string]*toolCall
	// used are harness message ids already spent on a closed message.
	used map[string]bool
}

type toolCall struct {
	// name is set while the call is announced and not yet published.
	name    string
	input   json.RawMessage
	content json.RawMessage
	output  json.RawMessage
	// sealed is set once the call has been published with its arguments.
	sealed bool
	done   bool
}

// Output is what one update translates to.
type Output struct {
	Events []agui.Event
	// SessionTotal, when not nil, is the harness's running total of tokens
	// for the whole session, counted from wherever the harness began. It
	// replaces the total before it and is never a turn's own usage: a
	// Meter works that out.
	SessionTotal []agui.TokenUsage
}

func (t *Translator) newID(prefix string) string {
	if t.NewID != nil {
		return t.NewID(prefix)
	}
	return ids.New(prefix)
}

// messageID picks the id of a message the harness may have named. An id the
// harness reuses after its message was closed cannot be used twice.
func (t *Translator) messageID(key, prefix string) string {
	if key == "" || t.used[key] {
		return t.newID(prefix)
	}
	if t.used == nil {
		t.used = map[string]bool{}
	}
	t.used[key] = true
	return key
}

func (t *Translator) closeText(out *[]agui.Event) {
	if t.text != "" {
		*out = append(*out, agui.Event{Type: agui.EventTypeTextMessageEnd, MessageID: t.text})
		t.text, t.textKey = "", ""
	}
}

func (t *Translator) closeReasoning(out *[]agui.Event) {
	if t.reasoning != "" {
		*out = append(*out,
			agui.Event{Type: agui.EventTypeReasoningMessageEnd, MessageID: t.reasoning},
			agui.Event{Type: agui.EventTypeReasoningEnd, MessageID: t.reasoning})
		t.reasoning, t.thoughtKey = "", ""
	}
}

// blockText is the text a content block contributes to a message.
func blockText(raw json.RawMessage) string {
	var b acp.ContentBlock
	if len(raw) == 0 || json.Unmarshal(raw, &b) != nil {
		return ""
	}
	switch b.Type {
	case "text":
		return b.Text
	case "resource_link":
		if b.Name != "" {
			return fmt.Sprintf("[%s](%s)", b.Name, b.URI)
		}
		return b.URI
	case "resource":
		var r struct {
			Text string `json:"text"`
		}
		_ = json.Unmarshal(b.Resource, &r)
		return r.Text
	}
	return ""
}

// Update translates one session update.
func (t *Translator) Update(u acp.Update) Output {
	var out Output
	switch u.SessionUpdate {
	case acp.UpdateAgentMessage:
		text := blockText(u.Content)
		if text == "" {
			break
		}
		t.closeReasoning(&out.Events)
		if t.text == "" || u.MessageID != t.textKey {
			t.closeText(&out.Events)
			t.text, t.textKey = t.messageID(u.MessageID, "msg"), u.MessageID
			out.Events = append(out.Events, agui.Event{Type: agui.EventTypeTextMessageStart, MessageID: t.text, Role: "assistant"})
		}
		out.Events = append(out.Events, agui.Event{Type: agui.EventTypeTextMessageContent, MessageID: t.text, Delta: agui.Text(text)})

	case acp.UpdateAgentThought:
		text := blockText(u.Content)
		if text == "" {
			break
		}
		t.closeText(&out.Events)
		if t.reasoning == "" || u.MessageID != t.thoughtKey {
			t.closeReasoning(&out.Events)
			t.reasoning, t.thoughtKey = t.messageID(u.MessageID, "rsn"), u.MessageID
			out.Events = append(out.Events,
				agui.Event{Type: agui.EventTypeReasoningStart, MessageID: t.reasoning},
				agui.Event{Type: agui.EventTypeReasoningMessageStart, MessageID: t.reasoning, Role: "reasoning"})
		}
		out.Events = append(out.Events, agui.Event{Type: agui.EventTypeReasoningMessageContent, MessageID: t.reasoning, Delta: agui.Text(text)})

	case acp.UpdateToolCall, acp.UpdateToolCallMore:
		t.tool(u, &out.Events)

	case acp.UpdatePlan:
		entries := u.Entries
		if entries == nil {
			entries = []acp.PlanEntry{}
		}
		content, _ := json.Marshal(map[string]any{"entries": entries})
		out.Events = append(out.Events, agui.Event{
			Type: agui.EventTypeActivitySnapshot, MessageID: PlanMessageID, ActivityType: PlanActivity, Content: content,
		})

	case acp.UpdateUsage:
		// Of what ACP reports here only the running total counts tokens
		// consumed. The context window's fill and the session's cost have
		// no place in AG-UI's usage and are left out.
		if u.CumulativeUsage != nil {
			out.SessionTotal = Usage(*u.CumulativeUsage)
		}
	}
	return out
}

// The activity message an agent's plan is shown as.
const (
	PlanMessageID = "plan"
	PlanActivity  = "plan"
)

func terminal(status string) bool { return status == acp.ToolCompleted || status == acp.ToolFailed }

// toolName picks a name for a tool call. ACP names tools only by title;
// harnesses that know the name say so outside the standard members.
func toolName(u acp.Update) string {
	if u.Name != "" {
		return u.Name
	}
	var meta struct {
		ClaudeCode struct {
			ToolName string `json:"toolName"`
		} `json:"claudeCode"`
	}
	if len(u.Meta) > 0 && json.Unmarshal(u.Meta, &meta) == nil && meta.ClaudeCode.ToolName != "" {
		return meta.ClaudeCode.ToolName
	}
	for _, name := range []string{u.Title, u.Kind} {
		if name != "" {
			return name
		}
	}
	return "tool"
}

func present(raw json.RawMessage) bool { return len(raw) > 0 && string(raw) != "null" }

// filled says whether a tool call's input is more than the empty object.
func filled(raw json.RawMessage) bool {
	if !present(raw) {
		return false
	}
	var object map[string]json.RawMessage
	return json.Unmarshal(raw, &object) != nil || len(object) > 0
}

func (t *Translator) tool(u acp.Update, out *[]agui.Event) {
	if u.ToolCallID == "" {
		return
	}
	call := t.tools[u.ToolCallID]
	fresh := call == nil
	if fresh {
		// An update for a call never announced still announces it. What is
		// said from here on comes after the call.
		t.closeText(out)
		t.closeReasoning(out)
		call = &toolCall{name: toolName(u)}
		if t.tools == nil {
			t.tools = map[string]*toolCall{}
		}
		t.tools[u.ToolCallID] = call
	}
	if call.done {
		return
	}
	// An input sent after the announcement is taken as the final one.
	revised := false
	if present(u.RawInput) && !call.sealed {
		revised = !fresh && filled(u.RawInput)
		call.input = u.RawInput
	}
	if present(u.Content) {
		call.content = u.Content
	}
	if present(u.RawOutput) {
		call.output = u.RawOutput
	}
	// AG-UI arguments can only be appended to, so they are sent once, and the
	// call is published with them: when the harness fills the input in, when
	// the call starts running with its input known, or when it is over.
	// An empty object is what a harness announces a call with before it knows
	// the input: it is not an input to settle on while more may come.
	if !call.sealed && (terminal(u.Status) || revised || (u.Status == acp.ToolInProgress && filled(call.input))) {
		t.seal(u.ToolCallID, call, out)
	}
	if terminal(u.Status) {
		call.done = true
		*out = append(*out, agui.Event{
			Type: agui.EventTypeToolCallResult, ToolCallID: u.ToolCallID, MessageID: "result-" + u.ToolCallID,
			Content: agui.Text(toolOutput(call, u.Status)),
		})
		// Nothing of a finished call is needed again but that it finished.
		call.content, call.output = nil, nil
	}
}

// seal publishes a tool call: its start, its arguments and their end at
// once, so that no run is ever left with a call half told.
func (t *Translator) seal(id string, call *toolCall, out *[]agui.Event) {
	input := string(call.input)
	if !present(call.input) {
		input = "{}"
	}
	// A call without a name was started by a translator that published the
	// start with the announcement, and handed over since.
	if call.name != "" {
		t.closeText(out)
		t.closeReasoning(out)
		*out = append(*out, agui.Event{Type: agui.EventTypeToolCallStart, ToolCallID: id, ToolCallName: call.name})
	}
	call.sealed, call.input, call.name = true, nil, ""
	*out = append(*out,
		agui.Event{Type: agui.EventTypeToolCallArgs, ToolCallID: id, Delta: agui.Text(input)},
		agui.Event{Type: agui.EventTypeToolCallEnd, ToolCallID: id})
}

// outputText is what a content block contributes to a tool call's output.
// AG-UI carries text only, so what is not text leaves a note that it was
// there instead of an output that looks empty.
func outputText(b acp.ContentBlock) string {
	raw, _ := json.Marshal(b)
	if text := blockText(raw); text != "" {
		return text
	}
	switch b.Type {
	case "image", "audio":
		return "[" + strings.TrimSpace(b.Type+" "+b.MimeType) + "]"
	case "resource":
		var r struct {
			URI      string `json:"uri"`
			MimeType string `json:"mimeType"`
		}
		_ = json.Unmarshal(b.Resource, &r)
		return "[" + strings.TrimSpace("resource "+r.URI) + "]"
	}
	return ""
}

// toolOutput renders a finished call's output as the text AG-UI carries.
func toolOutput(call *toolCall, status string) string {
	var items []acp.ToolCallContent
	_ = json.Unmarshal(call.content, &items)
	var parts []string
	for _, item := range items {
		switch item.Type {
		case "content":
			if item.Content != nil {
				if text := outputText(*item.Content); text != "" {
					parts = append(parts, text)
				}
			}
		case "diff":
			parts = append(parts, "Edited "+item.Path)
		case "terminal":
			parts = append(parts, "[terminal "+item.TerminalID+"]")
		case "session":
			parts = append(parts, "[session "+item.SessionID+"]")
		}
	}
	switch {
	case len(parts) > 0:
		return strings.Join(parts, "\n")
	case present(call.output):
		if text, ok := agui.TextOf(call.output); ok {
			return text
		}
		return string(call.output)
	case status == acp.ToolFailed:
		return "The tool call failed."
	}
	return ""
}

// End finishes the turn and resets the translator. Calls not yet published
// are, with the input known of them: nothing more will come. A turn that
// ended normally also closes what it left open; a cancelled one leaves that
// to whoever ends the run, which closes everything in order.
func (t *Translator) End(cancelled bool) []agui.Event {
	var out []agui.Event
	if !cancelled {
		t.closeText(&out)
		t.closeReasoning(&out)
	}
	for _, id := range t.unsealed() {
		t.seal(id, t.tools[id], &out)
	}
	*t = Translator{NewID: t.NewID}
	return out
}

// Suspend closes what the turn has open without ending it, for a run that
// may stop while its turn waits for an answer about the tool call asked.
// That call's arguments are as final as they get, and it is published. Other
// calls are not: the harness may still be filling them in, and a run that
// stops here would close them without their arguments. They are published
// in whichever run their arguments arrive in. Tool calls are remembered, so
// their results still find them when the turn goes on.
func (t *Translator) Suspend(asked string) []agui.Event {
	var out []agui.Event
	t.closeText(&out)
	t.closeReasoning(&out)
	if call := t.tools[asked]; call != nil && !call.sealed {
		t.seal(asked, call, &out)
	}
	return out
}

// translatorState is a Translator between two updates, as it is handed from
// one replica to another.
type translatorState struct {
	Text       string               `json:"text,omitempty"`
	TextKey    string               `json:"textKey,omitempty"`
	Reasoning  string               `json:"reasoning,omitempty"`
	ThoughtKey string               `json:"thoughtKey,omitempty"`
	Tools      map[string]toolState `json:"tools,omitempty"`
	Used       []string             `json:"used,omitempty"`
}

type toolState struct {
	Name    string          `json:"name,omitempty"`
	Input   json.RawMessage `json:"input,omitempty"`
	Content json.RawMessage `json:"content,omitempty"`
	Output  json.RawMessage `json:"output,omitempty"`
	Sealed  bool            `json:"sealed,omitempty"`
	Done    bool            `json:"done,omitempty"`
}

// State returns what another Translator needs to go on from here.
func (t *Translator) State() json.RawMessage {
	st := translatorState{Text: t.text, TextKey: t.textKey, Reasoning: t.reasoning, ThoughtKey: t.thoughtKey}
	if len(t.tools) > 0 {
		st.Tools = make(map[string]toolState, len(t.tools))
		for id, c := range t.tools {
			st.Tools[id] = toolState{Name: c.name, Input: c.input, Content: c.content, Output: c.output, Sealed: c.sealed, Done: c.done}
		}
	}
	for key := range t.used {
		st.Used = append(st.Used, key)
	}
	sort.Strings(st.Used)
	raw, _ := json.Marshal(st)
	return raw
}

// Restore puts the translator where State left another.
func (t *Translator) Restore(raw json.RawMessage) error {
	var st translatorState
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &st); err != nil {
			return err
		}
	}
	*t = Translator{NewID: t.NewID, text: st.Text, textKey: st.TextKey, reasoning: st.Reasoning, thoughtKey: st.ThoughtKey}
	for id, c := range st.Tools {
		if t.tools == nil {
			t.tools = map[string]*toolCall{}
		}
		t.tools[id] = &toolCall{name: c.Name, input: c.Input, content: c.Content, output: c.Output, sealed: c.Sealed, done: c.Done}
	}
	for _, key := range st.Used {
		if t.used == nil {
			t.used = map[string]bool{}
		}
		t.used[key] = true
	}
	return nil
}

// unsealed lists the tool calls not yet published, in a stable order.
func (t *Translator) unsealed() []string {
	var out []string
	for id, call := range t.tools {
		if !call.sealed {
			out = append(out, id)
		}
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

// Usage converts ACP token usage to AG-UI's: one entry per model where the
// harness splits it, otherwise one entry in all.
func Usage(u acp.Usage) []agui.TokenUsage {
	one := func(model string, u acp.Usage) agui.TokenUsage {
		return agui.TokenUsage{
			Model: model, InputTokens: u.InputTokens, OutputTokens: u.OutputTokens, TotalTokens: u.TotalTokens,
			ReasoningTokens: u.ThoughtTokens, CachedInputTokens: u.CachedReadTokens, CacheWriteInputTokens: u.CachedWriteTokens,
		}
	}
	if len(u.Models) == 0 {
		return []agui.TokenUsage{one("", u)}
	}
	out := make([]agui.TokenUsage, 0, len(u.Models))
	for _, m := range u.Models {
		out = append(out, one(m.Model, m.Usage))
	}
	return out
}

// Prompt builds the content of a prompt turn from the messages a run
// introduces. Only what a user or the application wrote can be forwarded:
// a live ACP session cannot be handed assistant or tool messages.
func Prompt(messages []agui.Message, caps acp.AgentCapabilities) ([]acp.ContentBlock, error) {
	var out []acp.ContentBlock
	for _, m := range messages {
		switch m.Role {
		case "user", "system", "developer":
		default:
			continue
		}
		if text, ok := agui.TextOf(m.Content); ok {
			if text != "" {
				out = append(out, acp.TextBlock(text))
			}
			continue
		}
		var parts []struct {
			Type     string `json:"type"`
			Text     string `json:"text"`
			MimeType string `json:"mimeType"`
			Data     string `json:"data"`
			URL      string `json:"url"`
			Filename string `json:"filename"`
			Source   *struct {
				Type     string `json:"type"`
				Value    string `json:"value"`
				MimeType string `json:"mimeType"`
			} `json:"source"`
		}
		if len(m.Content) == 0 || json.Unmarshal(m.Content, &parts) != nil {
			continue
		}
		for _, p := range parts {
			mime, data, url := p.MimeType, p.Data, p.URL
			if p.Source != nil {
				mime = p.Source.MimeType
				switch p.Source.Type {
				case "data":
					data = p.Source.Value
				case "url":
					url = p.Source.Value
				}
			}
			switch {
			case p.Type == "text":
				if p.Text != "" {
					out = append(out, acp.TextBlock(p.Text))
				}
			case data != "" && mime == "" && (p.Type == "image" || p.Type == "audio"):
				// ACP requires the type of the data.
				return nil, fmt.Errorf("message %q has %s content without a mimeType", m.ID, p.Type)
			case data != "" && (p.Type == "image" || strings.HasPrefix(mime, "image/")) && caps.PromptCapabilities.Image:
				out = append(out, acp.ContentBlock{Type: "image", Data: data, MimeType: mime})
			case data != "" && (p.Type == "audio" || strings.HasPrefix(mime, "audio/")) && caps.PromptCapabilities.Audio:
				out = append(out, acp.ContentBlock{Type: "audio", Data: data, MimeType: mime})
			case url != "":
				name := p.Filename
				if name == "" {
					name = url
				}
				out = append(out, acp.ContentBlock{Type: "resource_link", URI: url, Name: name, MimeType: mime})
			default:
				return nil, fmt.Errorf("message %q has %s content the agent does not accept", m.ID, p.Type)
			}
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("the run introduces nothing the agent can be sent")
	}
	return out, nil
}
