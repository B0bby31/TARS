// Package storetest is the behaviour every store.Store must have. Each
// implementation runs it.
package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

var ctx = context.Background()

func create(t *testing.T, st store.Store, id string, at time.Time, mutate func(*store.Session)) {
	t.Helper()
	err := st.WithSession(ctx, id, func(tx store.SessionTx) error {
		if tx.Session() != nil {
			return fmt.Errorf("session %s exists", id)
		}
		s := &store.Session{ID: id, Profile: "default", Status: api.SessionStatusQueued, CreatedAt: at, NextSeq: 1,
			Lifecycle: api.Lifecycle{RunTimeoutSeconds: 1, MaxLifetimeSeconds: 1, OnIdle: api.OnIdleClose}}
		if mutate != nil {
			mutate(s)
		}
		tx.PutSession(s)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func fleet(typ, session string) (string, func(int64) json.RawMessage) {
	return typ, func(seq int64) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"seq":%d,"type":%q,"sessionId":%q}`, seq, typ, session))
	}
}

// Run exercises a store. open returns a fresh, empty store.
func Run(t *testing.T, open func(t *testing.T) store.Store) {
	tests := map[string]func(*testing.T, store.Store){
		"SessionRoundTrip":     sessionRoundTrip,
		"FailedChangeIsUndone": failedChangeIsUndone,
		"EventsAndSequence":    eventsAndSequence,
		"ConcurrentWriters":    concurrentWriters,
		"Messages":             messages,
		"Runs":                 runs,
		"Commands":             commands,
		"Idempotency":          idempotency,
		"ListsAndFleet":        listsAndFleet,
		"Deadlines":            deadlines,
		"WakeUps":              wakeUps,
		"Prune":                prune,
		"PruneSessionKeys":     pruneSessionKeys,
		"Artifacts":            artifacts,
		"Views":                views,
		"Harnesses":            harnesses,
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			st := open(t)
			t.Cleanup(st.Close)
			test(t, st)
		})
	}
}

func sessionRoundTrip(t *testing.T, st store.Store) {
	if _, err := st.GetSession(ctx, "missing"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing session: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	later := now.Add(time.Hour)
	create(t, st, "s", now, func(s *store.Session) {
		s.Harness, s.Model = "claude", "claude-sonnet-4-6"
		s.Workspace = &api.SessionWorkspace{WorkspaceID: "ws", Ref: "main"}
		s.Usage = []agui.TokenUsage{{Model: "m", InputTokens: agui.Ptr(int64(3))}}
		s.ExpiresAt, s.CreatedBy, s.ParentID, s.Depth = &later, "alex", "parent", 2
		s.ProfileSnapshot = json.RawMessage(`{"name":"default"}`)
		s.TranslatorState = json.RawMessage(`{"text":["m1"]}`)
		s.Runtime = map[string]any{"sandboxName": "x"}
		s.AttachGeneration, s.RunOrdinal, s.ErrorMessage = 4, 2, "boom"
	})
	got, err := st.GetSession(ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	if got.Harness != "claude" || got.Model != "claude-sonnet-4-6" ||
		got.Workspace == nil || got.Workspace.Ref != "main" || *got.Usage[0].InputTokens != 3 || !got.ExpiresAt.Equal(later) ||
		got.CreatedBy != "alex" || got.ParentID != "parent" || got.Depth != 2 || got.AttachGeneration != 4 || got.RunOrdinal != 2 ||
		got.ErrorMessage != "boom" || got.Runtime["sandboxName"] != "x" || !got.CreatedAt.Equal(now) || got.NextSeq != 1 {
		t.Fatalf("round trip lost something: %+v", got)
	}
	var state struct{ Text []string }
	if json.Unmarshal(got.TranslatorState, &state) != nil || len(state.Text) != 1 {
		t.Fatalf("translator state: %s", got.TranslatorState)
	}
	// What a reader holds is its own copy.
	got.Status = api.SessionStatusClosed
	if again, _ := st.GetSession(ctx, "s"); again.Status != api.SessionStatusQueued {
		t.Fatal("a returned session aliases stored state")
	}
}

func failedChangeIsUndone(t *testing.T, st store.Store) {
	create(t, st, "s", time.Now(), nil)
	boom := errors.New("boom")
	err := st.WithSession(ctx, "s", func(tx store.SessionTx) error {
		s := tx.Session()
		s.Status = api.SessionStatusRunning
		tx.PutSession(s)
		tx.AppendEvent("r", agui.EventTypeRunStarted, json.RawMessage(`{"type":"RUN_STARTED"}`))
		tx.PutRun(&store.Run{SessionID: "s", ID: "r", Ordinal: 1, Status: api.RunStatusRunning, CreatedAt: time.Now()})
		if err := tx.InsertMessage(store.Message{Seq: 1, Message: agui.Message{ID: "m", Role: "user"}}, ""); err != nil {
			return err
		}
		tx.PutCommand(store.Command{ID: "c", SessionID: "s", Kind: store.CommandPrompt, CreatedAt: time.Now()})
		tx.AppendFleet(fleet(api.FleetSessionUpdated, "s"))
		tx.PutIdempotency(store.IdempotencyRecord{Path: "p", Key: "k", ExpiresAt: time.Now().Add(time.Hour)})
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("got %v", err)
	}
	s, _ := st.GetSession(ctx, "s")
	events, _ := st.ReadEvents(ctx, "s", 0, 0)
	msgs, _ := st.ListMessages(ctx, "s", 0)
	head, _, _ := st.FleetWatermark(ctx)
	_, runErr := st.GetRun(ctx, "s", "r")
	if s.Status != api.SessionStatusQueued || s.NextSeq != 1 || len(events) != 0 || len(msgs) != 0 || head != 0 || !errors.Is(runErr, store.ErrNotFound) {
		t.Fatalf("a failed change left traces: status %s nextSeq %d events %d messages %d fleet %d run %v", s.Status, s.NextSeq, len(events), len(msgs), head, runErr)
	}
	_ = st.WithSession(ctx, "s", func(tx store.SessionTx) error {
		if cmds, _ := tx.Commands(); len(cmds) != 0 {
			t.Fatalf("a failed change left %d commands", len(cmds))
		}
		if _, err := tx.Idempotency("", "p", "k"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("a failed change left an idempotency record: %v", err)
		}
		return nil
	})
	// Nothing can exist without its session.
	_ = st.WithSession(ctx, "ghost", func(tx store.SessionTx) error {
		if tx.Session() != nil {
			t.Fatal("ghost session exists")
		}
		return nil
	})
}

func eventsAndSequence(t *testing.T, st store.Store) {
	create(t, st, "s", time.Now(), nil)
	for batch := 0; batch < 3; batch++ {
		err := st.WithSession(ctx, "s", func(tx store.SessionTx) error {
			for i := 0; i < 4; i++ {
				want := int64(batch*4 + i + 1)
				if got := tx.AppendEvent("r", agui.EventTypeCustom, json.RawMessage(fmt.Sprintf(`{"n":%d}`, want))); got != want {
					return fmt.Errorf("event got seq %d, want %d", got, want)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	all, err := st.ReadEvents(ctx, "s", 0, 0)
	if err != nil || len(all) != 12 {
		t.Fatalf("read all: %d events, %v", len(all), err)
	}
	for i, ev := range all {
		var body struct{ N int64 }
		if ev.Seq != int64(i+1) || ev.RunID != "r" || ev.Type != agui.EventTypeCustom || ev.SessionID != "s" || json.Unmarshal(ev.Payload, &body) != nil || body.N != ev.Seq {
			t.Fatalf("event %d: %+v", i, ev)
		}
	}
	page, _ := st.ReadEvents(ctx, "s", 5, 3)
	if len(page) != 3 || page[0].Seq != 6 || page[2].Seq != 8 {
		t.Fatalf("page after 5: %+v", page)
	}
	if rest, _ := st.ReadEvents(ctx, "s", 12, 10); len(rest) != 0 {
		t.Fatalf("events after the head: %d", len(rest))
	}
	if s, _ := st.GetSession(ctx, "s"); s.NextSeq != 13 {
		t.Fatalf("nextSeq is %d", s.NextSeq)
	}
	if _, err := st.ReadEvents(ctx, "missing", 0, 0); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("events of a missing session: %v", err)
	}
}

// concurrentWriters checks that sequence numbers are allocated in commit
// order: a reader following the log never sees a gap or a number go back.
func concurrentWriters(t *testing.T, st store.Store) {
	const sessions, writers, perWriter = 3, 8, 25
	for i := 0; i < sessions; i++ {
		create(t, st, fmt.Sprintf("s%d", i), time.Now(), nil)
	}
	stop := make(chan struct{})
	problems := make(chan error, 16)
	var readers sync.WaitGroup
	// One reader per session log, and one on the fleet feed.
	follow := func(read func(after int64) ([]int64, error), want int64, name string) {
		defer readers.Done()
		last := int64(0)
		for {
			seqs, err := read(last)
			if err != nil {
				problems <- err
				return
			}
			for _, seq := range seqs {
				if seq != last+1 {
					problems <- fmt.Errorf("%s: seq %d followed %d", name, seq, last)
					return
				}
				last = seq
			}
			if last == want {
				return
			}
			select {
			case <-stop:
				problems <- fmt.Errorf("%s: stopped at %d of %d", name, last, want)
				return
			case <-time.After(time.Millisecond):
			}
		}
	}
	for i := 0; i < sessions; i++ {
		id := fmt.Sprintf("s%d", i)
		readers.Add(1)
		go follow(func(after int64) ([]int64, error) {
			events, err := st.ReadEvents(ctx, id, after, 0)
			seqs := make([]int64, len(events))
			for i, ev := range events {
				seqs[i] = ev.Seq
			}
			return seqs, err
		}, writers*perWriter, id)
	}
	readers.Add(1)
	go follow(func(after int64) ([]int64, error) {
		events, err := st.ReadFleetEvents(ctx, after, 0)
		seqs := make([]int64, len(events))
		for i, ev := range events {
			var body struct{ Seq int64 }
			if json.Unmarshal(ev.Payload, &body) != nil || body.Seq != ev.Seq {
				return nil, fmt.Errorf("fleet payload %s does not carry seq %d", ev.Payload, ev.Seq)
			}
			seqs[i] = ev.Seq
		}
		return seqs, err
	}, sessions*writers*perWriter, "fleet")

	var writing sync.WaitGroup
	for i := 0; i < sessions; i++ {
		id := fmt.Sprintf("s%d", i)
		for w := 0; w < writers; w++ {
			writing.Add(1)
			go func() {
				defer writing.Done()
				for n := 0; n < perWriter; n++ {
					err := st.WithSession(ctx, id, func(tx store.SessionTx) error {
						tx.AppendEvent("r", agui.EventTypeCustom, json.RawMessage(`{}`))
						tx.AppendFleet(fleet(api.FleetRunUpdated, id))
						return nil
					})
					if err != nil {
						problems <- err
						return
					}
				}
			}()
		}
	}
	writing.Wait()
	done := make(chan struct{})
	go func() { readers.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		close(stop)
		<-done
	}
	close(problems)
	for err := range problems {
		t.Error(err)
	}
}

func messages(t *testing.T, st store.Store) {
	create(t, st, "s", time.Now(), nil)
	msg := func(id, role string) agui.Message { return agui.Message{ID: id, Role: role, Content: agui.Text(id)} }
	err := st.WithSession(ctx, "s", func(tx store.SessionTx) error {
		for i, id := range []string{"a", "b", "c"} {
			if err := tx.InsertMessage(store.Message{Seq: int64(i + 1), RunID: "r1", Message: msg(id, "user")}, ""); err != nil {
				return err
			}
		}
		// The transaction sees its own writes.
		if refs, _ := tx.MessageIndex(); len(refs) != 3 {
			return fmt.Errorf("index inside the transaction has %d entries", len(refs))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	err = st.WithSession(ctx, "s", func(tx store.SessionTx) error {
		call := agui.Message{ID: "x", Role: "assistant", ToolCalls: []agui.ToolCall{{ID: "call", Type: "function", Function: agui.FunctionCall{Name: "f"}}}}
		if err := tx.InsertMessage(store.Message{Seq: 9, RunID: "r2", Message: call}, "a"); err != nil {
			return err
		}
		if err := tx.InsertMessage(store.Message{Seq: 10, RunID: "r2", Message: agui.Message{ID: "y", Role: "tool", ToolCallID: "call", Content: agui.Text("out")}}, "x"); err != nil {
			return err
		}
		if err := tx.UpdateMessage("b", func(m *agui.Message) { m.Content = agui.Text("changed") }); err != nil {
			return err
		}
		if err := tx.UpdateMessage("x", func(m *agui.Message) { m.ToolCalls[0].Function.Arguments = "{}" }); err != nil {
			return err
		}
		if err := tx.UpdateMessage("nope", func(*agui.Message) {}); !errors.Is(err, store.ErrNotFound) {
			return fmt.Errorf("updating a missing message: %v", err)
		}
		if err := tx.InsertMessage(store.Message{Message: msg("z", "user")}, "nope"); !errors.Is(err, store.ErrNotFound) {
			return fmt.Errorf("inserting after a missing message: %v", err)
		}
		refs, err := tx.MessageIndex()
		if err != nil {
			return err
		}
		order := ""
		for _, ref := range refs {
			order += ref.ID
		}
		if order != "axybc" || refs[1].CallIDs[0] != "call" || refs[2].ToolCallID != "call" || refs[2].Role != "tool" {
			return fmt.Errorf("index is %+v", refs)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	all, err := st.ListMessages(ctx, "s", 0)
	if err != nil || len(all) != 5 {
		t.Fatalf("list: %d, %v", len(all), err)
	}
	if text, _ := agui.TextOf(all[3].Content); all[1].ToolCalls[0].Function.Arguments != "{}" || text != "changed" {
		t.Fatalf("updates were lost: %+v", all)
	}
	early, _ := st.ListMessages(ctx, "s", 9)
	if len(early) != 3 || early[0].ID != "a" || early[2].ID != "c" {
		t.Fatalf("messages before seq 9: %+v", early)
	}
	_ = st.WithSession(ctx, "s", func(tx store.SessionTx) error {
		full, err := tx.Messages()
		if err != nil || len(full) != 5 || full[1].Seq != 9 || full[1].RunID != "r2" {
			t.Fatalf("messages in a transaction: %+v %v", full, err)
		}
		return nil
	})
}

func runs(t *testing.T, st store.Store) {
	create(t, st, "s", time.Now(), nil)
	base := time.Now().UTC().Truncate(time.Millisecond)
	for i := 1; i <= 5; i++ {
		err := st.WithSession(ctx, "s", func(tx store.SessionTx) error {
			started := base.Add(time.Duration(i) * time.Second)
			tx.PutRun(&store.Run{
				SessionID: "s", ID: fmt.Sprintf("r%d", i), Ordinal: int64(i), Status: api.RunStatusSucceeded, StartSeq: int64(i * 10),
				Outcome: &agui.RunFinishedOutcome{Type: "success"}, Result: json.RawMessage(`{"ok":true}`),
				Usage: []agui.TokenUsage{{Model: "m", TotalTokens: agui.Ptr(int64(i))}}, CreatedAt: base, StartedAt: &started,
				RequestHash: "h", Input: json.RawMessage(`{"messages":[]}`), ParentRunID: "p",
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	err := st.WithSession(ctx, "s", func(tx store.SessionTx) error {
		r, err := tx.Run("r2")
		if err != nil {
			return err
		}
		r.Status, r.Outcome, r.Error = api.RunStatusFailed, nil, &api.RunError{Code: "X", Message: "bad"}
		tx.PutRun(r)
		if again, _ := tx.Run("r2"); again.Status != api.RunStatusFailed {
			return errors.New("the transaction does not see its own run")
		}
		if _, err := tx.Run("nope"); !errors.Is(err, store.ErrNotFound) {
			return fmt.Errorf("missing run: %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	r, err := st.GetRun(ctx, "s", "r2")
	if err != nil || r.Status != api.RunStatusFailed || r.Error == nil || r.Error.Code != "X" || r.Outcome != nil || r.StartSeq != 20 ||
		string(r.Result) != `{"ok":true}` || *r.Usage[0].TotalTokens != 2 || r.RequestHash != "h" || r.ParentRunID != "p" || r.StartedAt == nil {
		t.Fatalf("run round trip: %+v %v", r, err)
	}
	var seen []string
	cursor := ""
	for {
		page, next, err := st.ListRuns(ctx, "s", store.Page{Limit: 2, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range page {
			seen = append(seen, r.ID)
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if fmt.Sprint(seen) != "[r1 r2 r3 r4 r5]" {
		t.Fatalf("runs in pages: %v", seen)
	}
	if _, _, err := st.ListRuns(ctx, "s", store.Page{Cursor: "!!"}); !errors.Is(err, store.ErrInvalidCursor) {
		t.Fatalf("bad cursor: %v", err)
	}
	if _, _, err := st.ListRuns(ctx, "missing", store.Page{}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("runs of a missing session: %v", err)
	}
	if _, err := st.GetRun(ctx, "s", "nope"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing run: %v", err)
	}
}

func commands(t *testing.T, st store.Store) {
	create(t, st, "s", time.Now(), nil)
	now := time.Now()
	_ = st.WithSession(ctx, "s", func(tx store.SessionTx) error {
		tx.PutCommand(store.Command{ID: "c1", SessionID: "s", Kind: store.CommandPrompt, RunID: "r1", CreatedAt: now})
		tx.PutCommand(store.Command{ID: "c2", SessionID: "s", Kind: store.CommandCancel, RunID: "r1", Payload: json.RawMessage(`{"a":1}`), CreatedAt: now.Add(time.Millisecond)})
		return nil
	})
	err := st.WithSession(ctx, "s", func(tx store.SessionTx) error {
		cmds, err := tx.Commands()
		if err != nil || len(cmds) != 2 || cmds[0].ID != "c1" || cmds[1].Kind != store.CommandCancel || cmds[1].RunID != "r1" {
			return fmt.Errorf("commands: %+v %v", cmds, err)
		}
		tx.DeleteCommand("c1")
		tx.PutCommand(store.Command{ID: "c3", SessionID: "s", Kind: store.CommandPrompt, RunID: "r2", CreatedAt: now.Add(2 * time.Millisecond)})
		if cmds, _ := tx.Commands(); len(cmds) != 2 || cmds[0].ID != "c2" || cmds[1].ID != "c3" {
			return fmt.Errorf("commands inside the transaction: %+v", cmds)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = st.WithSession(ctx, "s", func(tx store.SessionTx) error {
		if cmds, _ := tx.Commands(); len(cmds) != 2 || cmds[0].ID != "c2" || cmds[1].ID != "c3" {
			t.Fatalf("commands after commit: %+v", cmds)
		}
		return nil
	})
}

func idempotency(t *testing.T, st store.Store) {
	create(t, st, "s", time.Now(), nil)
	_ = st.WithSession(ctx, "s", func(tx store.SessionTx) error {
		tx.PutIdempotency(store.IdempotencyRecord{Principal: "p", Path: "POST /x", Key: "k", RequestHash: "h", SessionID: "s", RunID: "r", ExpiresAt: time.Now().Add(time.Hour)})
		tx.PutIdempotency(store.IdempotencyRecord{Principal: "p", Path: "POST /x", Key: "old", RequestHash: "h", SessionID: "s", RunID: "r", ExpiresAt: time.Now().Add(-time.Hour)})
		if rec, err := tx.Idempotency("p", "POST /x", "k"); err != nil || rec.RunID != "r" {
			t.Fatalf("own record: %+v %v", rec, err)
		}
		return nil
	})
	create(t, st, "other", time.Now(), nil)
	_ = st.WithSession(ctx, "other", func(tx store.SessionTx) error {
		rec, err := tx.Idempotency("p", "POST /x", "k")
		if err != nil || rec.RequestHash != "h" || rec.SessionID != "s" || rec.RunID != "r" {
			t.Fatalf("record from another session's transaction: %+v %v", rec, err)
		}
		for _, miss := range [][3]string{{"q", "POST /x", "k"}, {"p", "POST /y", "k"}, {"p", "POST /x", "j"}, {"p", "POST /x", "old"}} {
			if _, err := tx.Idempotency(miss[0], miss[1], miss[2]); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("lookup %v: %v", miss, err)
			}
		}
		return nil
	})
}

func listsAndFleet(t *testing.T, st store.Store) {
	base := time.Now().UTC().Truncate(time.Second)
	for i := 0; i < 7; i++ {
		id := fmt.Sprintf("s%d", i)
		create(t, st, id, base.Add(time.Duration(i/2)*time.Second), func(s *store.Session) {
			if i%2 == 1 {
				s.Status, s.Profile = api.SessionStatusIdle, "other"
			}
			if i == 6 {
				s.ParentID, s.Depth, s.Workspace = "s0", 1, &api.SessionWorkspace{WorkspaceID: "ws"}
			}
		})
		_ = st.WithSession(ctx, id, func(tx store.SessionTx) error {
			tx.AppendFleet(fleet(api.FleetSessionUpdated, id))
			return nil
		})
	}
	var order []string
	cursor, first := "", int64(-1)
	for {
		page, fleetSeq, next, err := st.ListSessions(ctx, store.SessionFilter{}, store.Page{Limit: 3, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		if first < 0 {
			first = fleetSeq
		}
		for _, s := range page {
			order = append(order, s.ID)
		}
		if next == "" {
			break
		}
		cursor = next
	}
	// Newest first, ties broken by id.
	if fmt.Sprint(order) != "[s6 s5 s4 s3 s2 s1 s0]" || first != 7 {
		t.Fatalf("sessions in pages: %v, fleetSeq %d", order, first)
	}
	count := func(f store.SessionFilter) int {
		items, _, _, err := st.ListSessions(ctx, f, store.Page{})
		if err != nil {
			t.Fatal(err)
		}
		return len(items)
	}
	one := 1
	for name, tc := range map[string]struct {
		f    store.SessionFilter
		want int
	}{
		"status":    {store.SessionFilter{Statuses: []api.SessionStatus{api.SessionStatusIdle}}, 3},
		"statuses":  {store.SessionFilter{Statuses: []api.SessionStatus{api.SessionStatusIdle, api.SessionStatusQueued}}, 7},
		"profile":   {store.SessionFilter{Profile: "other"}, 3},
		"parent":    {store.SessionFilter{ParentID: "s0"}, 1},
		"depth":     {store.SessionFilter{Depth: &one}, 1},
		"workspace": {store.SessionFilter{WorkspaceID: "ws"}, 1},
		"combined":  {store.SessionFilter{Profile: "other", Statuses: []api.SessionStatus{api.SessionStatusQueued}}, 0},
	} {
		if got := count(tc.f); got != tc.want {
			t.Errorf("filter %s matched %d sessions, want %d", name, got, tc.want)
		}
	}
	if _, _, _, err := st.ListSessions(ctx, store.SessionFilter{}, store.Page{Cursor: "%%"}); !errors.Is(err, store.ErrInvalidCursor) {
		t.Fatalf("bad cursor: %v", err)
	}
	if n, _ := st.CountSessions(ctx, api.SessionStatusIdle, api.SessionStatusClosed); n != 3 {
		t.Fatalf("count: %d", n)
	}
	if queued, _ := st.QueuedSessions(ctx, 2); fmt.Sprint(queued) != "[s0 s2]" {
		t.Fatalf("queued, oldest first: %v", queued)
	}
	_ = st.WithSession(ctx, "probe", func(tx store.SessionTx) error {
		if p, n, err := tx.Parent("s3"); err != nil || p.ID != "s3" || n != 0 {
			t.Fatalf("s3 as a parent: %+v %d %v", p, n, err)
		}
		if p, n, err := tx.Parent("s0"); err != nil || p.ID != "s0" || n != 1 {
			t.Fatalf("s0 as a parent: %+v %d %v", p, n, err)
		}
		if _, _, err := tx.Parent("nobody"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("an unknown parent: %v", err)
		}
		return nil
	})

	events, err := st.ReadFleetEvents(ctx, 4, 2)
	if err != nil || len(events) != 2 || events[0].Seq != 5 || events[0].Type != api.FleetSessionUpdated || events[0].SessionID != "s4" {
		t.Fatalf("fleet events after 4: %+v %v", events, err)
	}
	if head, pruned, _ := st.FleetWatermark(ctx); head != 7 || pruned != 0 {
		t.Fatalf("fleet watermark: head %d pruned %d", head, pruned)
	}
}

func deadlines(t *testing.T, st store.Store) {
	now := time.Now().UTC()
	past, future := now.Add(-time.Minute), now.Add(time.Minute)
	create(t, st, "due", now, func(s *store.Session) { s.NextDeadlineAt = &past })
	create(t, st, "later", now, func(s *store.Session) { s.NextDeadlineAt = &future })
	create(t, st, "never", now, nil)
	if due, err := st.DueSessions(ctx, now, 10); err != nil || fmt.Sprint(due) != "[due]" {
		t.Fatalf("due: %v %v", due, err)
	}
	if due, _ := st.DueSessions(ctx, future.Add(time.Second), 10); len(due) != 2 {
		t.Fatalf("due later: %v", due)
	}
}

func wakeUps(t *testing.T, st store.Store) {
	create(t, st, "s", time.Now(), func(s *store.Session) { s.Status = api.SessionStatusIdle })
	events, stopEvents := st.Subscribe(store.TopicSessionEvents("s"))
	cmds, stopCmds := st.Subscribe(store.TopicSessionCommands("s"))
	fleetWake, stopFleet := st.Subscribe(store.TopicFleet)
	other, stopOther := st.Subscribe(store.TopicSessionEvents("other"))
	admission, stopAdmission := st.Subscribe(store.TopicAdmission)
	defer stopEvents()
	defer stopCmds()
	defer stopFleet()
	defer stopOther()
	defer stopAdmission()
	woken := func(ch <-chan struct{}) bool {
		select {
		case <-ch:
			return true
		case <-time.After(2 * time.Second):
			return false
		}
	}
	quiet := func(ch <-chan struct{}) bool {
		select {
		case <-ch:
			return false
		case <-time.After(50 * time.Millisecond):
			return true
		}
	}
	_ = st.WithSession(ctx, "s", func(tx store.SessionTx) error {
		tx.AppendEvent("r", agui.EventTypeCustom, json.RawMessage(`{}`))
		tx.PutCommand(store.Command{ID: "c", SessionID: "s", Kind: store.CommandPrompt, CreatedAt: time.Now()})
		tx.AppendFleet(fleet(api.FleetRunUpdated, "s"))
		return nil
	})
	if !woken(events) || !woken(cmds) || !woken(fleetWake) {
		t.Fatal("a commit did not wake its subscribers")
	}
	// A wake-up is only a hint, so a stray one is allowed; drain any.
	quiet(other)
	quiet(admission)
	_ = st.WithSession(ctx, "s", func(tx store.SessionTx) error {
		s := tx.Session()
		s.Status = api.SessionStatusQueued
		tx.PutSession(s)
		return nil
	})
	if !woken(admission) {
		t.Fatal("a queued session did not wake admission")
	}
	st.Wake(store.TopicSessionEvents("other"))
	if !woken(other) {
		t.Fatal("Wake did not reach the subscriber")
	}
	stopOther()
	st.Wake(store.TopicSessionEvents("other"))
	if !quiet(other) {
		t.Fatal("a cancelled subscription was woken")
	}
}

func prune(t *testing.T, st store.Store) {
	now := time.Now().UTC()
	longAgo, recently := now.Add(-48*time.Hour), now.Add(-time.Hour)
	seed := func(id string, closedAt *time.Time) {
		create(t, st, id, now.Add(-72*time.Hour), func(s *store.Session) {
			if closedAt != nil {
				s.Status, s.ClosedAt = api.SessionStatusClosed, closedAt
			}
		})
		_ = st.WithSession(ctx, id, func(tx store.SessionTx) error {
			for i := 0; i < 3; i++ {
				tx.AppendEvent("r", agui.EventTypeCustom, json.RawMessage(`{}`))
			}
			tx.PutRun(&store.Run{SessionID: id, ID: "r", Ordinal: 1, Status: api.RunStatusSucceeded, CreatedAt: now})
			tx.AppendFleet(fleet(api.FleetSessionUpdated, id))
			tx.PutIdempotency(store.IdempotencyRecord{Path: "p", Key: id, RequestHash: "h", SessionID: id, RunID: "r", ExpiresAt: now.Add(time.Hour)})
			return nil
		})
	}
	seed("old", &longAgo)
	seed("recent", &recently)
	seed("open", nil)
	events := func(id string) int {
		got, err := st.ReadEvents(ctx, id, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		return len(got)
	}

	// Nothing is old enough yet for a week's retention.
	if out, err := st.Prune(ctx, store.Retention{Now: now, Events: 7 * 24 * time.Hour, Fleet: 24 * time.Hour, Sessions: 30 * 24 * time.Hour}); err != nil || out != (store.Pruned{}) {
		t.Fatalf("first prune: %+v %v", out, err)
	}
	// Events of sessions closed more than a day ago go; the sessions stay.
	out, err := st.Prune(ctx, store.Retention{Now: now, Events: 24 * time.Hour})
	if err != nil || out.Events != 3 || out.Sessions != 0 || out.FleetEvents != 0 {
		t.Fatalf("event prune: %+v %v", out, err)
	}
	old, _ := st.GetSession(ctx, "old")
	if events("old") != 0 || old.PrunedThroughSeq != 3 || old.NextSeq != 4 || events("recent") != 3 || events("open") != 3 {
		t.Fatalf("after the event prune: old has %d events and prunedThroughSeq %d", events("old"), old.PrunedThroughSeq)
	}
	// Sequence numbers go on from where they were.
	_ = st.WithSession(ctx, "old", func(tx store.SessionTx) error {
		if seq := tx.AppendEvent("r", agui.EventTypeCustom, json.RawMessage(`{}`)); seq != 4 {
			t.Fatalf("event after a prune got seq %d", seq)
		}
		return nil
	})

	// Fleet events and idempotency keys go by age.
	later := now.Add(2 * time.Hour)
	out, err = st.Prune(ctx, store.Retention{Now: later, Fleet: time.Hour})
	if err != nil || out.FleetEvents != 3 || out.IdempotencyKeys != 3 {
		t.Fatalf("fleet prune: %+v %v", out, err)
	}
	head, pruned, _ := st.FleetWatermark(ctx)
	if head != 3 || pruned != 3 {
		t.Fatalf("fleet watermark after prune: head %d pruned %d", head, pruned)
	}
	_ = st.WithSession(ctx, "open", func(tx store.SessionTx) error {
		tx.AppendFleet(fleet(api.FleetSessionUpdated, "open"))
		return nil
	})
	if got, _ := st.ReadFleetEvents(ctx, 0, 0); len(got) != 1 || got[0].Seq != 4 {
		t.Fatalf("fleet events after prune: %+v", got)
	}

	// Sessions closed long enough ago go altogether, with what hangs off them.
	out, err = st.Prune(ctx, store.Retention{Now: now, Sessions: 24 * time.Hour})
	if err != nil || out.Sessions != 1 {
		t.Fatalf("session prune: %+v %v", out, err)
	}
	if _, err := st.GetSession(ctx, "old"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("pruned session: %v", err)
	}
	if _, err := st.GetRun(ctx, "old", "r"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("run of a pruned session: %v", err)
	}
	if _, err := st.GetSession(ctx, "recent"); err != nil {
		t.Fatal(err)
	}
}

// pruneSessionKeys: an idempotency key does not outlive the session it
// points at, so a replay after the session was pruned finds nothing rather
// than a record of a session that is not there.
func pruneSessionKeys(t *testing.T, st store.Store) {
	now := time.Now().UTC()
	longAgo := now.Add(-48 * time.Hour)
	key := func(id string) store.IdempotencyRecord {
		return store.IdempotencyRecord{Principal: "p", Path: "POST /x", Key: id, RequestHash: "h", SessionID: id, RunID: "r", ExpiresAt: now.Add(time.Hour)}
	}
	for _, id := range []string{"gone", "kept"} {
		create(t, st, id, now.Add(-72*time.Hour), func(s *store.Session) {
			if id == "gone" {
				s.Status, s.ClosedAt = api.SessionStatusClosed, &longAgo
			}
		})
		_ = st.WithSession(ctx, id, func(tx store.SessionTx) error {
			tx.PutIdempotency(key(id))
			return nil
		})
	}
	out, err := st.Prune(ctx, store.Retention{Now: now, Sessions: 24 * time.Hour})
	if err != nil || out.Sessions != 1 || out.IdempotencyKeys != 1 {
		t.Fatalf("prune: %+v %v", out, err)
	}
	err = st.WithSession(ctx, "gone", func(tx store.SessionTx) error {
		if tx.Session() != nil {
			t.Fatal("the pruned session is still there")
		}
		if rec, err := tx.Idempotency("p", "POST /x", "gone"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("key of a pruned session: %+v %v", rec, err)
		}
		if rec, err := tx.Idempotency("p", "POST /x", "kept"); err != nil || rec.SessionID != "kept" {
			t.Fatalf("key of a kept session: %+v %v", rec, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// IdempotencyClock checks that keys expire by the clock the store was
// opened with, which now reads and the test moves; it is far from the wall
// clock's time.
func IdempotencyClock(t *testing.T, st store.Store, now *time.Time) {
	create(t, st, "s", *now, nil)
	lookup := func() error {
		var found error
		err := st.WithSession(ctx, "s", func(tx store.SessionTx) error {
			_, found = tx.Idempotency("p", "POST /x", "k")
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return found
	}
	put := func() {
		err := st.WithSession(ctx, "s", func(tx store.SessionTx) error {
			tx.PutIdempotency(store.IdempotencyRecord{Principal: "p", Path: "POST /x", Key: "k", RequestHash: "h", SessionID: "s", RunID: "r", ExpiresAt: now.Add(time.Hour)})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	put()
	if err := lookup(); err != nil {
		t.Fatalf("a key that has not expired by the store's clock: %v", err)
	}
	*now = now.Add(2 * time.Hour)
	if err := lookup(); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("a key that has expired by the store's clock: %v", err)
	}
	// An expired key gives way to a new one.
	put()
	if err := lookup(); err != nil {
		t.Fatalf("a key put over an expired one: %v", err)
	}
}

func artifacts(t *testing.T, st store.Store) {
	if _, _, err := st.ListArtifacts(ctx, "missing", store.Page{}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("artifacts of a missing session: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	create(t, st, "s1", now, nil)
	create(t, st, "s2", now, nil)
	put := func(session string, a store.Artifact) {
		t.Helper()
		if err := st.WithSession(ctx, session, func(tx store.SessionTx) error {
			tx.PutArtifact(&a)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i, id := range []string{"a1", "a2", "a3"} {
		put("s1", store.Artifact{
			ID: id, SessionID: "s1", RunID: "r1", Name: id + ".txt", MimeType: "text/plain", SizeBytes: int64(i + 1),
			SHA256: "abc", Status: store.ArtifactReady, CreatedAt: now.Add(time.Duration(i) * time.Second),
		})
	}
	put("s1", store.Artifact{ID: "a4", SessionID: "s1", Name: "pending.bin", MimeType: "application/octet-stream", Status: store.ArtifactPending, CreatedAt: now.Add(time.Minute)})
	put("s2", store.Artifact{ID: "a1", SessionID: "s2", Name: "other.txt", MimeType: "text/plain", Status: store.ArtifactReady, CreatedAt: now})

	got, err := st.GetArtifact(ctx, "s1", "a2")
	if err != nil || got.Name != "a2.txt" || got.SizeBytes != 2 || got.RunID != "r1" || !got.CreatedAt.Equal(now.Add(time.Second)) {
		t.Fatalf("GetArtifact = %+v, %v", got, err)
	}
	if got, err := st.GetArtifact(ctx, "s1", "a4"); err != nil || got.Status != store.ArtifactPending {
		t.Fatalf("a pending artifact: %+v, %v", got, err)
	}
	if _, err := st.GetArtifact(ctx, "s2", "a2"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("another session's artifact: %v", err)
	}

	// Newest first, ready only, in pages.
	var ids []string
	page := store.Page{Limit: 2}
	for {
		items, next, err := st.ListArtifacts(ctx, "s1", page)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range items {
			ids = append(ids, a.ID)
		}
		if next == "" {
			break
		}
		page.Cursor = next
	}
	if strings.Join(ids, ",") != "a3,a2,a1" {
		t.Fatalf("listed %v", ids)
	}

	// Confirming an upload is an update, seen by the next transaction.
	if err := st.WithSession(ctx, "s1", func(tx store.SessionTx) error {
		all, err := tx.Artifacts()
		if err != nil {
			return err
		}
		if len(all) != 4 || all[3].ID != "a4" {
			t.Errorf("the transaction sees %d artifacts", len(all))
		}
		all[3].Status = store.ArtifactReady
		tx.PutArtifact(all[3])
		again, err := tx.Artifacts()
		if err != nil {
			return err
		}
		if len(again) != 4 || again[3].Status != store.ArtifactReady {
			t.Errorf("a transaction does not see its own change")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if items, _, err := st.ListArtifacts(ctx, "s1", store.Page{}); err != nil || len(items) != 4 || items[0].ID != "a4" {
		t.Fatalf("after confirming: %d artifacts, %v", len(items), err)
	}
}

func views(t *testing.T, st store.Store) {
	if _, err := st.ListViews(ctx, "missing"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("views of a missing session: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	create(t, st, "s1", now, nil)
	create(t, st, "s2", now, nil)
	if got, err := st.ListViews(ctx, "s1"); err != nil || len(got) != 0 {
		t.Fatalf("views of a new session: %v, %v", got, err)
	}
	if err := st.WithSession(ctx, "s1", func(tx store.SessionTx) error {
		tx.PutView(&store.View{ID: "v2", SessionID: "s1", Kind: "vnc", Status: store.ViewActive, Metadata: map[string]any{"width": float64(1280)}, CreatedAt: now.Add(time.Second)})
		tx.PutView(&store.View{ID: "v1", SessionID: "s1", Kind: "terminal_pty", Status: store.ViewActive, CreatedAt: now})
		all, err := tx.Views()
		if err != nil || len(all) != 2 || all[0].ID != "v1" || all[1].ID != "v2" {
			t.Errorf("the transaction sees %v, %v", all, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.WithSession(ctx, "s2", func(tx store.SessionTx) error {
		tx.PutView(&store.View{ID: "v1", SessionID: "s2", Kind: "vnc", Status: store.ViewActive, CreatedAt: now})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Changed in place: status, metadata and the announcement.
	if err := st.WithSession(ctx, "s1", func(tx store.SessionTx) error {
		all, err := tx.Views()
		if err != nil || len(all) != 2 {
			t.Fatalf("views: %v, %v", all, err)
		}
		all[0].Status, all[0].Announced = store.ViewClosed, true
		tx.PutView(all[0])
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	got, err := st.ListViews(ctx, "s1")
	if err != nil || len(got) != 2 {
		t.Fatalf("ListViews = %v, %v", got, err)
	}
	if v := got[0]; v.ID != "v1" || v.Kind != "terminal_pty" || v.Status != store.ViewClosed || !v.Announced || v.Metadata != nil || !v.CreatedAt.Equal(now) || v.SessionID != "s1" {
		t.Errorf("first view: %+v", v)
	}
	if v := got[1]; v.ID != "v2" || v.Status != store.ViewActive || v.Announced || v.Metadata["width"] != float64(1280) {
		t.Errorf("second view: %+v", v)
	}
}

func harnesses(t *testing.T, st store.Store) {
	if _, err := st.GetHarness(ctx, "claude"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing harness get: %v", err)
	}
	if err := st.DeleteHarness(ctx, "claude"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing harness delete: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	claude := &store.HarnessRecord{
		Harness:           "claude",
		DisplayName:       "Claude Code",
		Status:            api.HarnessAuthStatusAuthenticated,
		AuthMethods:       []api.HarnessAuthMethod{api.HarnessAuthMethodApiKey, api.HarnessAuthMethodOauth},
		DefaultModel:      "claude-sonnet-4-6",
		Models:            []api.HarnessModel{{ModelID: "claude-sonnet-4-6", Name: "Claude Sonnet 4.6"}},
		ModelsRefreshedAt: &now,
	}
	agy := &store.HarnessRecord{
		Harness:     "agy",
		DisplayName: "AGY",
		Status:      api.HarnessAuthStatusUnauthenticated,
		AuthMethods: []api.HarnessAuthMethod{api.HarnessAuthMethodOauth},
	}
	if err := st.PutHarness(ctx, claude); err != nil {
		t.Fatal(err)
	}
	if err := st.PutHarness(ctx, agy); err != nil {
		t.Fatal(err)
	}
	// Mutating caller value after Put must not affect stored state.
	claude.Status = api.HarnessAuthStatusError
	got, err := st.GetHarness(ctx, "claude")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != api.HarnessAuthStatusAuthenticated || got.DisplayName != "Claude Code" ||
		got.DefaultModel != "claude-sonnet-4-6" || len(got.AuthMethods) != 2 || len(got.Models) != 1 ||
		got.Models[0].ModelID != "claude-sonnet-4-6" || got.ModelsRefreshedAt == nil || !got.ModelsRefreshedAt.Equal(now) {
		t.Fatalf("GetHarness(claude) = %+v", got)
	}
	// Mutating returned value must not affect stored state.
	got.Models[0].Name = "tampered"
	again, err := st.GetHarness(ctx, "claude")
	if err != nil || again.Models[0].Name != "Claude Sonnet 4.6" {
		t.Fatalf("returned harness aliases stored state: %+v, %v", again, err)
	}
	list, err := st.ListHarnesses(ctx)
	if err != nil || len(list) != 2 || list[0].Harness != "agy" || list[1].Harness != "claude" {
		t.Fatalf("ListHarnesses = %+v, %v", list, err)
	}
	// Upsert updates existing record.
	updated := again.Clone()
	updated.Status = api.HarnessAuthStatusExpired
	updated.ErrorMessage = "token expired"
	updated.Models = nil
	if err := st.PutHarness(ctx, updated); err != nil {
		t.Fatal(err)
	}
	got, err = st.GetHarness(ctx, "claude")
	if err != nil || got.Status != api.HarnessAuthStatusExpired || got.ErrorMessage != "token expired" || len(got.Models) != 0 {
		t.Fatalf("after upsert: %+v, %v", got, err)
	}
	if err := st.DeleteHarness(ctx, "claude"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetHarness(ctx, "claude"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("after delete: %v", err)
	}
}
