package conformance

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

func init() {
	scripted := all(needsSessions, needsScripted)
	register(
		Check{Name: "events/replay", Needs: scripted, Run: checkReplay},
		Check{Name: "events/live", Needs: scripted, Run: checkLive},
		Check{Name: "fleet/feed", Needs: scripted, Run: checkFleetFeed},
		Check{Name: "sessions/logs", Needs: scripted, Run: checkLogs},
	)
}

// log reads a session's events from a cursor until its seq reaches through.
func (e *Env) log(ctx context.Context, thread, query string, through int64, opts ...RequestOption) ([]event, error) {
	path := "/v1/sessions/" + thread + "/events"
	if query != "" {
		path += "?" + query
	}
	s, res, err := e.Open(ctx, http.MethodGet, path, nil, opts...)
	if err != nil {
		return nil, err
	}
	if res != nil {
		return nil, fmt.Errorf("GET %s answered %d %s", path, res.Status, res.ErrorCode())
	}
	defer s.Close()
	events, _, err := e.read(s, func(ev event) bool { return ev.Seq >= through })
	return events, err
}

func checkReplay(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("replay")
	defer e.closeSession(ctx, thread)
	first, err := e.runStream(ctx, runInput(thread, "r1", []any{userMessage("u1", script(
		fakeharness.Step{Think: "hmm"},
		fakeharness.Step{Say: "a reply long enough to arrive in pieces", Chunks: 8},
		fakeharness.Step{Tool: &fakeharness.ToolStep{ID: "call-1", Title: "tool", Output: "ok"}},
		fakeharness.Step{Say: "the end", Chunks: 3},
	))}, nil))
	if err != nil {
		return err
	}
	if _, err := e.sessionStatus(ctx, thread, api.SessionStatusIdle); err != nil {
		return err
	}
	history, err := e.history(ctx, thread, userMessage("u2", say("second")))
	if err != nil {
		return err
	}
	second, err := e.runStream(ctx, runInput(thread, "r2", history, nil))
	if err != nil {
		return err
	}
	head := second[len(second)-1].Seq

	// The whole log, as stored.
	full, err := e.log(ctx, thread, "compact=false", head)
	if err != nil {
		return err
	}
	p.add(wellOrdered(full))
	posted := append(append([]event{}, first...), second...)
	if len(full) != len(posted) {
		p.addf("GET /events?compact=false has %d events, the two POST streams had %d", len(full), len(posted))
	} else {
		for i := range full {
			if full[i].Seq != posted[i].Seq || full[i].Type != posted[i].Type {
				p.addf("event %d is seq %d %s on GET /events but seq %d %s on the POST stream", i, full[i].Seq, full[i].Type, posted[i].Seq, posted[i].Type)
				break
			}
		}
	}
	starts := 0
	for _, ev := range full {
		if ev.Type == agui.EventTypeRunStarted {
			starts++
			input, _ := ev.Fields["input"].(object)
			messages, _ := input["messages"].([]any)
			if len(messages) != 1 {
				p.addf("RUN_STARTED of %s echoes %d messages, want only the one the run introduced", ev.str("runId"), len(messages))
			}
		}
	}
	if starts != 2 {
		p.addf("the log has %d RUN_STARTED events, want 2", starts)
	}

	// A cursor continues strictly after it, by header or by query.
	for _, at := range []int{0, len(full) / 2, len(full) - 2} {
		cursor := full[at].Seq
		for _, via := range []string{"query", "header"} {
			var tail []event
			if via == "query" {
				tail, err = e.log(ctx, thread, fmt.Sprintf("afterSeq=%d", cursor), head)
			} else {
				tail, err = e.log(ctx, thread, "", head, WithHeader("Last-Event-ID", fmt.Sprint(cursor)))
			}
			if err != nil {
				p.addf("resume after %d by %s: %v", cursor, via, err)
				continue
			}
			want := full[at+1:]
			if len(tail) != len(want) || tail[0].Seq != want[0].Seq {
				p.addf("resume after %d by %s returned %d events starting at %d, want %d starting at %d", cursor, via, len(tail), tail[0].Seq, len(want), want[0].Seq)
			}
		}
	}

	// A cold attach may compact, but must tell the same story.
	compacted, err := e.log(ctx, thread, "", head)
	if err != nil {
		return err
	}
	p.add(wellOrdered(compacted))
	if len(compacted) > len(full) {
		p.addf("the compacted replay has more events (%d) than the log (%d)", len(compacted), len(full))
	}
	if text(compacted) != text(full) {
		p.addf("the compacted replay reads %q, the log %q", text(compacted), text(full))
	}
	if compacted[len(compacted)-1].Seq != head {
		p.addf("the compacted replay ends at seq %d, want %d", compacted[len(compacted)-1].Seq, head)
	}
	// Every frame id must be a safe cursor: resuming from it loses nothing.
	for _, ev := range compacted {
		if ev.Type != agui.EventTypeTextMessageContent || ev.Seq == head {
			continue
		}
		tail, err := e.log(ctx, thread, fmt.Sprintf("afterSeq=%d", ev.Seq), head)
		if err != nil {
			return err
		}
		seen := ""
		for _, c := range compacted {
			if c.Seq <= ev.Seq {
				seen += text([]event{c})
			}
		}
		if seen+text(tail) != text(full) {
			p.addf("resuming from compacted frame %d loses or repeats text: %q", ev.Seq, seen+text(tail))
		}
		break
	}
	return p.err()
}

func checkLive(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("live")
	defer e.closeSession(ctx, thread)
	accepted, err := e.submit(ctx, runInput(thread, "r1", []any{userMessage("u1", script(
		fakeharness.Step{Say: "before the pause"},
		fakeharness.Step{SleepMs: 700},
		fakeharness.Step{Say: " and after it"},
	))}, nil))
	if err != nil {
		return err
	}
	if accepted.Run.Status != api.RunStatusQueued && accepted.Run.Status != api.RunStatusRunning {
		p.addf("a freshly accepted run is %s", accepted.Run.Status)
	}
	// A viewer attaching mid-run gets the replay and then the live events on
	// one connection, and the stream stays open after the run.
	s, res, err := e.Open(ctx, http.MethodGet, "/v1/sessions/"+thread+"/events", nil)
	if err != nil || res != nil {
		return fmt.Errorf("open events: %v %v", err, res)
	}
	defer s.Close()
	events, ended, err := e.read(s, event.terminal)
	if err != nil {
		return err
	}
	p.add(wellOrdered(events))
	if ended {
		p.addf("GET /events ended by itself")
	}
	if got := text(events); got != "before the pause and after it" {
		p.addf("the attached viewer read %q", got)
	}

	// While a run is running, the messages snapshot stops just before it.
	thread2 := newID("live")
	defer e.closeSession(ctx, thread2)
	hang, err := e.hanging(ctx, thread2, "r1", nil)
	if err != nil {
		return err
	}
	defer hang.Close()
	if _, _, err := e.read(hang, func(ev event) bool { return ev.Type == agui.EventTypeTextMessageContent }); err != nil {
		return err
	}
	snapshot, err := e.messages(ctx, thread2)
	if err != nil {
		return err
	}
	if snapshot.Seq != 0 || snapshot.LatestRunID != nil || len(snapshot.Messages) != 0 {
		p.addf("the snapshot during run 1 is seq %d latestRunId %v with %d messages, want 0, null and none", snapshot.Seq, snapshot.LatestRunID, len(snapshot.Messages))
	}
	running, err := e.run(ctx, thread2, "r1")
	if err != nil {
		return err
	}
	if running.Status != api.RunStatusRunning || running.StartSeq == nil || *running.StartSeq != 1 {
		p.addf("the running run is %s with startSeq %v", running.Status, running.StartSeq)
	}
	sess, err := e.session(ctx, thread2)
	if err != nil {
		return err
	}
	if sess.Status != api.SessionStatusRunning || sess.ActiveRunID == nil || *sess.ActiveRunID != "r1" {
		p.addf("the session is %s with activeRunId %v during its run", sess.Status, sess.ActiveRunID)
	}
	return p.err()
}

// fleetEvent validates a frame of the fleet feed.
func (e *Env) fleetEvent(f Frame) (api.FleetEvent, error) {
	var ev api.FleetEvent
	seq, err := f.Seq()
	if err != nil {
		return ev, err
	}
	if err := e.Contract.ValidateComponent("FleetEvent", f.Data); err != nil {
		return ev, fmt.Errorf("fleet frame %d does not match the contract: %w: %s", seq, err, truncate(f.Data))
	}
	if err := json.Unmarshal(f.Data, &ev); err != nil {
		return ev, err
	}
	if ev.Seq != seq || ev.Type != f.Event {
		return ev, fmt.Errorf("fleet frame has id %d event %q but data seq %d type %q", seq, f.Event, ev.Seq, ev.Type)
	}
	return ev, nil
}

func checkFleetFeed(ctx context.Context, e *Env) error {
	var p problems
	var list api.SessionList
	res, err := e.Get(ctx, "/v1/sessions?limit=1")
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return err
	}
	if err := res.Decode(&list); err != nil {
		return err
	}
	// Subscribing from the list's watermark misses nothing that follows.
	fromList, res, err := e.Open(ctx, http.MethodGet, fmt.Sprintf("/v1/events?afterSeq=%d", list.FleetSeq), nil)
	if err != nil || res != nil {
		return fmt.Errorf("open fleet feed: %v %v", err, res)
	}
	defer fromList.Close()
	// Without a cursor the feed starts at the head.
	fromHead, res, err := e.Open(ctx, http.MethodGet, "/v1/events", nil)
	if err != nil || res != nil {
		return fmt.Errorf("open fleet feed: %v %v", err, res)
	}
	defer fromHead.Close()
	time.Sleep(100 * time.Millisecond)

	thread := newID("fleet")
	if _, err := e.runStream(ctx, runInput(thread, "r1", []any{userMessage("u1", say("x"))}, object{"lifecycle": object{"idleTtlSeconds": 0}})); err != nil {
		return err
	}
	if _, err := e.sessionStatus(ctx, thread, api.SessionStatusClosed); err != nil {
		return err
	}

	collect := func(s *Stream, name string) {
		var statuses, runStatuses []string
		last := list.FleetSeq
		deadline := time.Now().Add(e.Patience)
		for {
			f, err := s.Next(time.Until(deadline))
			if err != nil {
				p.addf("%s: %v (session statuses so far %v, run statuses %v)", name, err, statuses, runStatuses)
				return
			}
			ev, err := e.fleetEvent(f)
			if err != nil {
				p.addf("%s: %v", name, err)
				return
			}
			if ev.Seq <= last {
				p.addf("%s: fleet seq %d after %d", name, ev.Seq, last)
			}
			last = ev.Seq
			if ev.SessionID != thread {
				continue
			}
			switch ev.Type {
			case api.FleetSessionUpdated:
				statuses = append(statuses, string(ev.Status))
			case api.FleetRunUpdated:
				runStatuses = append(runStatuses, string(ev.Status))
			}
			if ev.Type == api.FleetSessionUpdated && ev.Status == string(api.SessionStatusClosed) {
				got := strings.Join(statuses, ",")
				if !strings.HasPrefix(got, "queued,") || !strings.Contains(got, "running") || !strings.HasSuffix(got, ",closed") {
					p.addf("%s: session.updated statuses were %s; want creation as queued, running, then closed", name, got)
				}
				if runs := strings.Join(runStatuses, ","); !strings.Contains(runs, "running") || !strings.HasSuffix(runs, "succeeded") {
					p.addf("%s: run.updated statuses were %s; want running and then succeeded", name, runs)
				}
				return
			}
		}
	}
	collect(fromList, "from the list watermark")
	collect(fromHead, "from the head")
	return p.err()
}

func checkLogs(ctx context.Context, e *Env) error {
	var p problems
	thread := newID("logs")
	defer e.closeSession(ctx, thread)
	if _, err := e.runStream(ctx, runInput(thread, "r1", []any{userMessage("u1", say("x"))}, nil)); err != nil {
		return err
	}
	res, err := e.Get(ctx, "/v1/sessions/"+thread+"/logs", WithHeader("Accept", "text/plain"))
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		p.addf("log snapshot: %v", err)
	} else if ct := res.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		p.addf("log snapshot has content type %q", ct)
	}
	return p.err()
}
