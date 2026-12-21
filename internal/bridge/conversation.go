package bridge

import (
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
)

// MessageStore is the part of a store transaction the reducer writes to.
type MessageStore interface {
	MessageIndex() ([]store.MessageRef, error)
	InsertMessage(m store.Message, after string) error
	UpdateMessage(id string, mutate func(*agui.Message)) error
}

// Reducer keeps the canonical conversation in step with the events of one
// transaction. It follows the rules AG-UI clients use to build their message
// list, because a client's next request is checked against the result by
// message id and order. Activity messages are not part of the conversation.
type Reducer struct {
	tx    MessageStore
	index []store.MessageRef
	// Deltas are gathered per message and written once by Flush.
	text      map[string]string
	args      map[string]string
	textOrder []string
	argsOrder []string
}

// NewReducer starts a reducer on a transaction.
func NewReducer(tx MessageStore) (*Reducer, error) {
	index, err := tx.MessageIndex()
	if err != nil {
		return nil, err
	}
	return &Reducer{tx: tx, index: index, text: map[string]string{}, args: map[string]string{}}, nil
}

func (r *Reducer) find(id string) int {
	for i := range r.index {
		if r.index[i].ID == id {
			return i
		}
	}
	return -1
}

// holder returns the position of the newest message holding a tool call.
func (r *Reducer) holder(callID string) int {
	for i := len(r.index) - 1; i >= 0; i-- {
		for _, id := range r.index[i].CallIDs {
			if id == callID {
				return i
			}
		}
	}
	return -1
}

func (r *Reducer) insert(seq int64, runID string, m agui.Message, at int) error {
	after := ""
	if at > 0 {
		after = r.index[at-1].ID
	}
	if at == len(r.index) {
		after = ""
	}
	if at == 0 && len(r.index) > 0 {
		// Nothing is ever placed before the first message.
		at, after = len(r.index), ""
	}
	if err := r.tx.InsertMessage(store.Message{Seq: seq, RunID: runID, Message: m}, after); err != nil {
		return err
	}
	r.index = append(r.index, store.MessageRef{})
	copy(r.index[at+1:], r.index[at:])
	r.index[at] = store.RefOf(m)
	return nil
}

// Add appends a message as it is, for the messages a run's input introduces.
func (r *Reducer) Add(seq int64, runID string, m agui.Message) error {
	return r.insert(seq, runID, m, len(r.index))
}

// Apply folds one event into the conversation.
func (r *Reducer) Apply(seq int64, runID string, ev *agui.Event) error {
	switch ev.Type {
	case agui.EventTypeTextMessageStart:
		if r.find(ev.MessageID) >= 0 {
			return nil
		}
		role := ev.Role
		if role == "" {
			role = "assistant"
		}
		return r.Add(seq, runID, agui.Message{ID: ev.MessageID, Role: role, Name: ev.Name, Content: agui.Text("")})

	case agui.EventTypeReasoningMessageStart:
		if r.find(ev.MessageID) >= 0 {
			return nil
		}
		return r.Add(seq, runID, agui.Message{ID: ev.MessageID, Role: "reasoning", Content: agui.Text("")})

	case agui.EventTypeTextMessageContent, agui.EventTypeReasoningMessageContent:
		delta, _ := agui.TextOf(ev.Delta)
		if _, seen := r.text[ev.MessageID]; !seen {
			r.textOrder = append(r.textOrder, ev.MessageID)
		}
		r.text[ev.MessageID] += delta

	case agui.EventTypeToolCallStart:
		if r.holder(ev.ToolCallID) >= 0 {
			return nil
		}
		call := agui.ToolCall{ID: ev.ToolCallID, Type: "function", Function: agui.FunctionCall{Name: ev.ToolCallName}}
		if at := r.find(ev.ParentMessageID); ev.ParentMessageID != "" && at >= 0 && r.index[at].Role == "assistant" {
			r.index[at].CallIDs = append(r.index[at].CallIDs, call.ID)
			return r.tx.UpdateMessage(ev.ParentMessageID, func(m *agui.Message) { m.ToolCalls = append(m.ToolCalls, call) })
		} else if at >= 0 || ev.ParentMessageID == "" {
			return r.Add(seq, runID, agui.Message{ID: ev.ToolCallID, Role: "assistant", ToolCalls: []agui.ToolCall{call}})
		}
		return r.Add(seq, runID, agui.Message{ID: ev.ParentMessageID, Role: "assistant", ToolCalls: []agui.ToolCall{call}})

	case agui.EventTypeToolCallArgs:
		delta, _ := agui.TextOf(ev.Delta)
		if _, seen := r.args[ev.ToolCallID]; !seen {
			r.argsOrder = append(r.argsOrder, ev.ToolCallID)
		}
		r.args[ev.ToolCallID] += delta

	case agui.EventTypeToolCallResult:
		content := ev.Content
		if at := r.find(ev.MessageID); at >= 0 {
			return r.tx.UpdateMessage(ev.MessageID, func(m *agui.Message) { m.Content = content })
		}
		msg := agui.Message{ID: ev.MessageID, Role: "tool", ToolCallID: ev.ToolCallID, Content: content}
		at := len(r.index)
		if h := r.holder(ev.ToolCallID); h >= 0 {
			// Directly after the call, behind any results already there.
			at = h + 1
			for at < len(r.index) && r.index[at].Role == "tool" {
				at++
			}
		}
		return r.insert(seq, runID, msg, at)
	}
	return nil
}

// Flush writes the gathered deltas.
func (r *Reducer) Flush() error {
	for _, id := range r.textOrder {
		delta := r.text[id]
		if r.find(id) < 0 || delta == "" {
			continue
		}
		err := r.tx.UpdateMessage(id, func(m *agui.Message) {
			text, _ := agui.TextOf(m.Content)
			m.Content = agui.Text(text + delta)
		})
		if err != nil {
			return err
		}
	}
	for _, callID := range r.argsOrder {
		delta := r.args[callID]
		h := r.holder(callID)
		if h < 0 || delta == "" {
			continue
		}
		err := r.tx.UpdateMessage(r.index[h].ID, func(m *agui.Message) {
			for i := range m.ToolCalls {
				if m.ToolCalls[i].ID == callID {
					m.ToolCalls[i].Function.Arguments += delta
				}
			}
		})
		if err != nil {
			return err
		}
	}
	r.text, r.args, r.textOrder, r.argsOrder = map[string]string{}, map[string]string{}, nil, nil
	return nil
}
