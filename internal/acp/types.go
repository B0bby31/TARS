package acp

import "encoding/json"

// ProtocolVersion is the ACP major version this client speaks.
const ProtocolVersion = 1

// Methods.
const (
	MethodInitialize             = "initialize"
	MethodSessionNew             = "session/new"
	MethodSessionLoad            = "session/load"
	MethodSessionPrompt          = "session/prompt"
	MethodSessionCancel          = "session/cancel"
	MethodSessionUpdate          = "session/update"
	MethodSessionSetModel        = "session/set_model"
	MethodSessionSetConfigOption = "session/set_config_option"
	MethodRequestPermission      = "session/request_permission"
)

// Stop reasons of a prompt turn.
const (
	StopEndTurn         = "end_turn"
	StopMaxTokens       = "max_tokens"
	StopMaxTurnRequests = "max_turn_requests"
	StopRefusal         = "refusal"
	StopCancelled       = "cancelled"
)

// Kinds of session update.
const (
	UpdateUserMessage  = "user_message_chunk"
	UpdateAgentMessage = "agent_message_chunk"
	UpdateAgentThought = "agent_thought_chunk"
	UpdateToolCall     = "tool_call"
	UpdateToolCallMore = "tool_call_update"
	UpdatePlan         = "plan"
	UpdateUsage        = "usage_update"
)

// Tool call statuses.
const (
	ToolPending    = "pending"
	ToolInProgress = "in_progress"
	ToolCompleted  = "completed"
	ToolFailed     = "failed"
)

// Implementation names a client or an agent. ACP requires the version, so
// it is written even when it is empty.
type Implementation struct {
	Name    string `json:"name"`
	Title   string `json:"title,omitempty"`
	Version string `json:"version"`
}

// FSCapabilities are the file operations a client offers an agent.
type FSCapabilities struct {
	ReadTextFile  bool `json:"readTextFile"`
	WriteTextFile bool `json:"writeTextFile"`
}

// ClientCapabilities are what a client offers an agent.
type ClientCapabilities struct {
	FS       FSCapabilities `json:"fs"`
	Terminal bool           `json:"terminal"`
}

// InitializeRequest opens a connection.
type InitializeRequest struct {
	ProtocolVersion    int                `json:"protocolVersion"`
	ClientCapabilities ClientCapabilities `json:"clientCapabilities"`
	ClientInfo         *Implementation    `json:"clientInfo,omitempty"`
}

// AgentCapabilities are what an agent supports.
type AgentCapabilities struct {
	LoadSession        bool `json:"loadSession"`
	PromptCapabilities struct {
		Image           bool `json:"image"`
		Audio           bool `json:"audio"`
		EmbeddedContext bool `json:"embeddedContext"`
	} `json:"promptCapabilities"`
	MCPCapabilities struct {
		HTTP bool `json:"http"`
		SSE  bool `json:"sse"`
	} `json:"mcpCapabilities"`
}

// InitializeResponse answers InitializeRequest.
type InitializeResponse struct {
	ProtocolVersion   int               `json:"protocolVersion"`
	AgentCapabilities AgentCapabilities `json:"agentCapabilities"`
	AgentInfo         *Implementation   `json:"agentInfo,omitempty"`
	AuthMethods       []json.RawMessage `json:"authMethods,omitempty"`
}

// NameValue is an HTTP header or an environment variable.
type NameValue struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// MCPServer is an MCP server an agent is told to connect to. Type is "http"
// or "sse"; empty or "stdio" means a stdio server started from Command.
type MCPServer struct {
	Type    string      `json:"type,omitempty"`
	Name    string      `json:"name"`
	URL     string      `json:"url,omitempty"`
	Headers []NameValue `json:"headers,omitempty"`
	Command string      `json:"command,omitempty"`
	Args    []string    `json:"args,omitempty"`
	Env     []NameValue `json:"env,omitempty"`
}

// MarshalJSON writes the members each transport requires, empty lists
// included.
func (s MCPServer) MarshalJSON() ([]byte, error) {
	nv := func(v []NameValue) []NameValue {
		if v == nil {
			return []NameValue{}
		}
		return v
	}
	if s.Stdio() {
		// ACP's stdio shape has no type member.
		args := s.Args
		if args == nil {
			args = []string{}
		}
		return json.Marshal(struct {
			Name    string      `json:"name"`
			Command string      `json:"command"`
			Args    []string    `json:"args"`
			Env     []NameValue `json:"env"`
		}{s.Name, s.Command, args, nv(s.Env)})
	}
	return json.Marshal(struct {
		Type    string      `json:"type"`
		Name    string      `json:"name"`
		URL     string      `json:"url"`
		Headers []NameValue `json:"headers"`
	}{s.Type, s.Name, s.URL, nv(s.Headers)})
}

// Stdio says whether the server is started as a process, which every agent
// supports, rather than reached over HTTP.
func (s MCPServer) Stdio() bool { return s.Type == "" || s.Type == "stdio" }

// SessionRequest is the body of session/new and, with SessionID, of
// session/load.
type SessionRequest struct {
	SessionID  string      `json:"sessionId,omitempty"`
	Cwd        string      `json:"cwd"`
	MCPServers []MCPServer `json:"mcpServers"`
	// Meta is passed to the harness as given; ACP reserves it for
	// extensions, which is where a harness takes its own options.
	Meta json.RawMessage `json:"_meta,omitempty"`
}

// SessionModelInfo describes one model advertised by an ACP agent.
type SessionModelInfo struct {
	ModelID     string `json:"modelId"`
	Name        string `json:"name,omitempty"`
	Description string `json:"description,omitempty"`
}

// SessionModelState holds the current and available models returned by
// session/new.
type SessionModelState struct {
	CurrentModelID  string             `json:"currentModelId,omitempty"`
	AvailableModels []SessionModelInfo `json:"availableModels,omitempty"`
}

// SessionConfigSelectOption is one selectable value of a session config option.
type SessionConfigSelectOption struct {
	Value       string `json:"value"`
	Name        string `json:"name,omitempty"`
	Description string `json:"description,omitempty"`
}

// SessionConfigOptionGroup groups selectable options in a session config option.
type SessionConfigOptionGroup struct {
	Group   string                      `json:"group,omitempty"`
	Name    string                      `json:"name,omitempty"`
	Options []SessionConfigSelectOption `json:"options,omitempty"`
}

// SessionConfigOption is one configuration option returned by session/new.
type SessionConfigOption struct {
	ID           string          `json:"id"`
	Name         string          `json:"name,omitempty"`
	Description  string          `json:"description,omitempty"`
	Category     string          `json:"category,omitempty"`
	Type         string          `json:"type,omitempty"`
	CurrentValue json.RawMessage `json:"currentValue,omitempty"`
	Options      json.RawMessage `json:"options,omitempty"`
}

// ParseConfigSelectOptions decodes either a flat list of select options or a
// grouped list of option groups from a SessionConfigOption.Options payload.
func ParseConfigSelectOptions(raw json.RawMessage) []SessionConfigSelectOption {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var items []struct {
		Value       string                      `json:"value"`
		Name        string                      `json:"name,omitempty"`
		Description string                      `json:"description,omitempty"`
		Options     []SessionConfigSelectOption `json:"options,omitempty"`
	}
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil
	}
	var out []SessionConfigSelectOption
	for _, item := range items {
		if len(item.Options) > 0 {
			for _, sub := range item.Options {
				if sub.Value != "" {
					out = append(out, sub)
				}
			}
			continue
		}
		if item.Value != "" {
			out = append(out, SessionConfigSelectOption{
				Value:       item.Value,
				Name:        item.Name,
				Description: item.Description,
			})
		}
	}
	return out
}

// SetModelRequest is the body of session/set_model.
type SetModelRequest struct {
	SessionID string `json:"sessionId"`
	ModelID   string `json:"modelId"`
}

// SetConfigOptionRequest is the body of session/set_config_option.
type SetConfigOptionRequest struct {
	SessionID string `json:"sessionId"`
	ConfigID  string `json:"configId"`
	Value     string `json:"value"`
}

// NewSessionResponse answers session/new.
type NewSessionResponse struct {
	SessionID     string                `json:"sessionId"`
	Models        *SessionModelState    `json:"models,omitempty"`
	ConfigOptions []SessionConfigOption `json:"configOptions,omitempty"`
}

// ContentBlock is a piece of a prompt or of agent output. Only the members
// its Type uses are set.
type ContentBlock struct {
	Type     string          `json:"type"`
	Text     string          `json:"text,omitempty"`
	Data     string          `json:"data,omitempty"`
	MimeType string          `json:"mimeType,omitempty"`
	URI      string          `json:"uri,omitempty"`
	Name     string          `json:"name,omitempty"`
	Resource json.RawMessage `json:"resource,omitempty"`
}

// MarshalJSON writes the members ACP requires of the block's type even when
// they are empty: mimeType on an image or audio block.
func (b ContentBlock) MarshalJSON() ([]byte, error) {
	type plain ContentBlock
	if b.Type != "image" && b.Type != "audio" {
		return json.Marshal(plain(b))
	}
	return json.Marshal(struct {
		plain
		MimeType string `json:"mimeType"`
	}{plain(b), b.MimeType})
}

// TextBlock is a text content block.
func TextBlock(text string) ContentBlock { return ContentBlock{Type: "text", Text: text} }

// PromptRequest starts a prompt turn.
type PromptRequest struct {
	SessionID string         `json:"sessionId"`
	Prompt    []ContentBlock `json:"prompt"`
}

// Usage is a count of tokens. ACP has it only in drafts: as the session's
// running total in a usage_update (cumulativeUsage), and as a turn's own
// count on the answer to its prompt. This client reads both.
type Usage struct {
	TotalTokens       *int64 `json:"totalTokens,omitempty"`
	InputTokens       *int64 `json:"inputTokens,omitempty"`
	OutputTokens      *int64 `json:"outputTokens,omitempty"`
	ThoughtTokens     *int64 `json:"thoughtTokens,omitempty"`
	CachedReadTokens  *int64 `json:"cachedReadTokens,omitempty"`
	CachedWriteTokens *int64 `json:"cachedWriteTokens,omitempty"`
	// Models, where an agent reports it, splits the usage by model.
	Models []ModelUsage `json:"models,omitempty"`
}

// ModelUsage is the usage of one model.
type ModelUsage struct {
	Model string `json:"model"`
	Usage Usage  `json:"usage"`
}

// PromptResponse ends a prompt turn. Usage is not in ACP v1, but
// claude-agent-acp reports what the turn used here and nowhere else.
type PromptResponse struct {
	StopReason string `json:"stopReason"`
	Usage      *Usage `json:"usage,omitempty"`
}

// Cost is what a session has cost so far.
type Cost struct {
	Amount   float64 `json:"amount"`
	Currency string  `json:"currency"`
}

// CancelNotification asks an agent to stop the turn in flight.
type CancelNotification struct {
	SessionID string `json:"sessionId"`
}

// ToolCallContent is one item of a tool call's output.
type ToolCallContent struct {
	// Type is "content", "diff", "terminal" or "session".
	Type       string        `json:"type"`
	Content    *ContentBlock `json:"content,omitempty"`
	Path       string        `json:"path,omitempty"`
	OldText    *string       `json:"oldText,omitempty"`
	NewText    *string       `json:"newText,omitempty"`
	TerminalID string        `json:"terminalId,omitempty"`
	SessionID  string        `json:"sessionId,omitempty"`
}

// PlanEntry is one step of an agent's plan.
type PlanEntry struct {
	Content  string `json:"content"`
	Priority string `json:"priority,omitempty"`
	Status   string `json:"status,omitempty"`
}

// Update is a session/update: the union of every kind, of which a value
// uses the members its SessionUpdate selects.
type Update struct {
	SessionUpdate string `json:"sessionUpdate"`

	// Message and thought chunks.
	Content   json.RawMessage `json:"content,omitempty"`
	MessageID string          `json:"messageId,omitempty"`

	// Tool calls. Content above holds a list of ToolCallContent for these.
	ToolCallID string          `json:"toolCallId,omitempty"`
	Title      string          `json:"title,omitempty"`
	Name       string          `json:"name,omitempty"`
	Kind       string          `json:"kind,omitempty"`
	Status     string          `json:"status,omitempty"`
	RawInput   json.RawMessage `json:"rawInput,omitempty"`
	RawOutput  json.RawMessage `json:"rawOutput,omitempty"`
	Meta       json.RawMessage `json:"_meta,omitempty"`

	// Plans.
	Entries []PlanEntry `json:"entries,omitempty"`

	// Usage. Used and Size are the tokens in the context window and its
	// size, and Cost what the session has cost: none of them says what a
	// turn consumed. CumulativeUsage, a draft of ACP, is the running total
	// of the session and its subagents, from wherever the agent counts; a
	// value replaces the one before, and a lower one means the agent began
	// again.
	Used            *int64 `json:"used,omitempty"`
	Size            *int64 `json:"size,omitempty"`
	Cost            *Cost  `json:"cost,omitempty"`
	CumulativeUsage *Usage `json:"cumulativeUsage,omitempty"`
}

// SessionNotification is the body of session/update.
type SessionNotification struct {
	SessionID string `json:"sessionId"`
	Update    Update `json:"update"`
}

// PermissionOption is one answer an agent offers to a permission request.
type PermissionOption struct {
	OptionID string `json:"optionId"`
	Name     string `json:"name"`
	// Kind is allow_once, allow_always, reject_once or reject_always.
	Kind string `json:"kind"`
}

// PermissionRequest is the body of session/request_permission.
type PermissionRequest struct {
	SessionID string             `json:"sessionId"`
	ToolCall  Update             `json:"toolCall"`
	Options   []PermissionOption `json:"options"`
}

// PermissionOutcome is the answer to a permission request: Outcome is
// "selected" with an OptionID, or "cancelled".
type PermissionOutcome struct {
	Outcome  string `json:"outcome"`
	OptionID string `json:"optionId,omitempty"`
}

// PermissionResponse answers a permission request.
type PermissionResponse struct {
	Outcome PermissionOutcome `json:"outcome"`
}
