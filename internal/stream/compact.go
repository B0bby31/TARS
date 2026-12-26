package stream

import (
	"encoding/json"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
)

// merger compacts a replay: adjacent deltas of one message or tool call
// become one frame, stamped with the highest sequence number it covers.
//
// Only adjacent deltas are merged. A frame with id N therefore still means
// that everything up to N has been delivered, so a client that reconnects
// from any frame it received misses nothing.
type merger struct {
	pending *store.Event
	key     string
	delta   string
	count   int
}

// deltaKey returns what a delta event belongs to, or "" for other events.
func deltaKey(ev store.Event) (key, delta string) {
	var member string
	switch ev.Type {
	case agui.EventTypeTextMessageContent, agui.EventTypeReasoningMessageContent:
		member = "messageId"
	case agui.EventTypeToolCallArgs:
		member = "toolCallId"
	default:
		return "", ""
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(ev.Payload, &fields); err != nil {
		return "", ""
	}
	var id string
	if json.Unmarshal(fields[member], &id) != nil || json.Unmarshal(fields["delta"], &delta) != nil || id == "" {
		return "", ""
	}
	return string(ev.Type) + "\x00" + ev.RunID + "\x00" + id, delta
}

// push takes the next event and returns the events ready to send. A nil
// merger passes events through.
func (m *merger) push(ev store.Event) []store.Event {
	if m == nil {
		return []store.Event{ev}
	}
	key, delta := deltaKey(ev)
	if key != "" && m.pending != nil && key == m.key {
		m.delta += delta
		m.count++
		m.pending.Seq = ev.Seq
		return nil
	}
	out := m.flush()
	if key == "" {
		return append(out, ev)
	}
	m.pending, m.key, m.delta, m.count = &ev, key, delta, 1
	return out
}

// flush returns the merged frame in progress, if any.
func (m *merger) flush() []store.Event {
	if m == nil || m.pending == nil {
		return nil
	}
	ev := *m.pending
	if m.count > 1 {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(ev.Payload, &fields); err == nil {
			fields["delta"], _ = json.Marshal(m.delta)
			if merged, err := json.Marshal(fields); err == nil {
				ev.Payload = merged
			}
		}
	}
	m.pending = nil
	return []store.Event{ev}
}
