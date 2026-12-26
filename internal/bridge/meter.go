package bridge

import "github.com/b0bby31/tars/pkg/agui"

// Meter works out what each prompt turn used from the running totals a
// harness reports. ACP's cumulativeUsage counts the whole session, from a
// point the harness chooses; a run is charged only what its turn added.
// The zero Meter is ready, and it is plain data: a link hands it to the
// next one with its state.
type Meter struct {
	// Last is the newest total the harness reported.
	Last []agui.TokenUsage `json:"last,omitempty"`
	// Base is the total when the turn in flight began.
	Base []agui.TokenUsage `json:"base,omitempty"`
	// Before is what the turn used under totals the harness has since
	// begun again from.
	Before []agui.TokenUsage `json:"before,omitempty"`
}

// Begin starts a turn: what was used until now is not the turn's.
func (m *Meter) Begin() { m.Base, m.Before = m.Last, nil }

// Report takes a new total and returns what the turn in flight has used so
// far. Between turns the result is of no use, but the total still counts.
func (m *Meter) Report(total []agui.TokenUsage) []agui.TokenUsage {
	if lower(total, m.Last) {
		// The harness began its total again. What the turn had used under
		// the old one is kept; the new one counts from nothing.
		m.Before, m.Base = addUsage(m.Before, subUsage(m.Last, m.Base)), nil
	}
	m.Last = total
	return addUsage(m.Before, subUsage(total, m.Base))
}

func same(a, b agui.TokenUsage) bool { return a.Provider == b.Provider && a.Model == b.Model }

// counters lists the counts of a usage entry, for reading and for writing.
func counters(u *agui.TokenUsage) []**int64 {
	return []**int64{&u.InputTokens, &u.OutputTokens, &u.TotalTokens, &u.ReasoningTokens, &u.CachedInputTokens, &u.CacheWriteInputTokens}
}

// lower says whether any count of total is below what it was in last, which
// a total that only grows never is.
func lower(total, last []agui.TokenUsage) bool {
	for i := range last {
		for j := range total {
			if !same(total[j], last[i]) {
				continue
			}
			was, is := counters(&last[i]), counters(&total[j])
			for k := range was {
				if *was[k] != nil && *is[k] != nil && **is[k] < **was[k] {
					return true
				}
			}
		}
	}
	return false
}

// combine applies op to the counts of each entry of a and its match in b.
// What only b has, a count or a whole entry, is taken over when keep says so.
func combine(a, b []agui.TokenUsage, keep bool, op func(x, y int64) int64) []agui.TokenUsage {
	if len(b) == 0 {
		return a
	}
	out := make([]agui.TokenUsage, 0, len(a)+len(b))
	used := make([]bool, len(b))
	for _, u := range a {
		for j := range b {
			if !same(u, b[j]) {
				continue
			}
			used[j] = true
			x, y := counters(&u), counters(&b[j])
			for k := range x {
				switch {
				case *x[k] != nil && *y[k] != nil:
					*x[k] = agui.Ptr(op(**x[k], **y[k]))
				case *x[k] == nil && keep:
					*x[k] = *y[k]
				}
			}
		}
		out = append(out, u)
	}
	for j := range b {
		if keep && !used[j] {
			out = append(out, b[j])
		}
	}
	return out
}

func addUsage(a, b []agui.TokenUsage) []agui.TokenUsage {
	if len(a) == 0 {
		return b
	}
	return combine(a, b, true, func(x, y int64) int64 { return x + y })
}

// subUsage is a less b, never below zero.
func subUsage(a, b []agui.TokenUsage) []agui.TokenUsage {
	return combine(a, b, false, func(x, y int64) int64 { return max(x-y, 0) })
}
