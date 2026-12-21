package app_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/controlmcp"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/internal/store/postgres/pgtest"
	"github.com/b0bby31/tars/internal/stream"
)

const token = "test-token"

// replica is one orchestrator on a shared database.
type replica struct {
	app *app.App
	srv *httptest.Server
	// kill stops the replica the way a crash would look to its clients.
	kill func()
}

// startReplica runs a replica on the schema. With agents false it serves the
// API but admits no sessions, so agents live on another replica.
func startReplica(t *testing.T, url, schema string, agents bool, tune func(*engine.Config)) *replica {
	t.Helper()
	cfg := fast()
	cfg.NoAdmission = !agents
	if tune != nil {
		tune(&cfg)
	}
	a := app.New(app.Config{Token: token, Store: pgtest.OpenSchema(t, url, schema), Engine: cfg, Stream: stream.Options{Keepalive: 100 * time.Millisecond}})
	a.Start()
	srv := httptest.NewServer(a.Handler)
	a.SetControlURL(srv.URL + controlmcp.Path)
	var once sync.Once
	r := &replica{app: a, srv: srv}
	r.kill = func() {
		once.Do(func() {
			srv.CloseClientConnections()
			srv.Close()
			a.Close()
		})
	}
	t.Cleanup(r.kill)
	return r
}

type frame struct {
	seq  int64
	typ  string
	data map[string]any
}

// call sends a request and returns the response.
func (r *replica) call(t *testing.T, method, path string, body any, headers ...string) *http.Response {
	t.Helper()
	var rd io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		rd = bytes.NewReader(raw)
	}
	req, _ := http.NewRequest(method, r.srv.URL+path, rd)
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	return res
}

// get decodes a JSON response.
func (r *replica) get(t *testing.T, path string) map[string]any {
	t.Helper()
	res := r.call(t, http.MethodGet, path, nil)
	defer res.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("GET %s: %d %v", path, res.StatusCode, err)
	}
	return out
}

// frames reads SSE frames until stop says so, the stream ends or time runs
// out. It reports whether the stream ended.
func frames(t *testing.T, res *http.Response, stop func(frame) bool) (out []frame, ended bool) {
	t.Helper()
	if res.StatusCode != http.StatusOK || !strings.HasPrefix(res.Header.Get("Content-Type"), "text/event-stream") {
		body, _ := io.ReadAll(res.Body)
		t.Fatalf("not a stream: %d %s", res.StatusCode, body)
	}
	timer := time.AfterFunc(20*time.Second, func() { res.Body.Close() })
	defer timer.Stop()
	sc := bufio.NewScanner(res.Body)
	sc.Buffer(nil, 1<<20)
	var f frame
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "id: "):
			f.seq, _ = strconv.ParseInt(line[4:], 10, 64)
		case strings.HasPrefix(line, "data: "):
			if err := json.Unmarshal([]byte(line[6:]), &f.data); err != nil {
				t.Fatalf("frame %q: %v", line, err)
			}
			f.typ, _ = f.data["type"].(string)
			if f.seq == 0 {
				// The fleet's opening frame carries no id.
				f.data = nil
			}
		case line == "":
			if f.data != nil {
				out = append(out, f)
				if stop != nil && stop(f) {
					return out, false
				}
			}
			f = frame{}
		}
	}
	return out, true
}

func prompt(thread, run, msg string, steps ...fakeharness.Step) map[string]any {
	return map[string]any{
		"threadId": thread, "runId": run, "protocolVersion": "1.0",
		"messages": []any{map[string]any{"id": msg, "role": "user", "content": fakeharness.Script{Steps: steps}.Prompt("")}},
	}
}

func textOf(fs []frame) string {
	var b strings.Builder
	for _, f := range fs {
		if f.typ == "TEXT_MESSAGE_CONTENT" {
			b.WriteString(f.data["delta"].(string))
		}
	}
	return b.String()
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// TestReplicaDiesMidStream: the client streams a run from one replica while
// the agent is attached to another. The client's replica dies mid-stream;
// the client resumes on a third by cursor and sees every event exactly once.
func TestReplicaDiesMidStream(t *testing.T) {
	url, schema := pgtest.Schema(t)
	front := startReplica(t, url, schema, false, nil)
	other := startReplica(t, url, schema, false, nil)
	startReplica(t, url, schema, true, nil) // holds the agent

	const want = "one two three four five six seven eight nine ten eleven twelve"
	res := front.call(t, http.MethodPost, "/v1/sessions", prompt("s-kill", "r1", "m1",
		fakeharness.Step{Say: want, Chunks: 12, SleepMs: 40}, fakeharness.Step{SleepMs: 300}, fakeharness.Step{Say: " done"}),
		"Accept", "text/event-stream")
	first, ended := frames(t, res, func(f frame) bool { return f.typ == "TEXT_MESSAGE_CONTENT" })
	if ended {
		t.Fatalf("the stream ended early: %+v", first)
	}
	front.kill()
	res.Body.Close()
	cursor := first[len(first)-1].seq

	res = other.call(t, http.MethodGet, "/v1/sessions/s-kill/events", nil, "Accept", "text/event-stream", "Last-Event-ID", strconv.FormatInt(cursor, 10))
	rest, _ := frames(t, res, func(f frame) bool { return f.typ == "RUN_FINISHED" || f.typ == "RUN_ERROR" })
	res.Body.Close()

	all := append(first, rest...)
	for i, f := range all {
		if f.seq != int64(i)+all[0].seq {
			t.Fatalf("frame %d has seq %d: events were lost or repeated across the reconnect", i, f.seq)
		}
	}
	if last := all[len(all)-1]; last.typ != "RUN_FINISHED" {
		t.Fatalf("the run ended with %v", last.data)
	}
	if got := textOf(all); got != want+" done" {
		t.Fatalf("text across the reconnect = %q", got)
	}

	// A full replay from any replica is the same log.
	res = other.call(t, http.MethodGet, "/v1/sessions/s-kill/events?compact=false&afterSeq=0", nil, "Accept", "text/event-stream")
	replay, _ := frames(t, res, func(f frame) bool { return f.typ == "RUN_FINISHED" })
	res.Body.Close()
	if len(replay) != len(all) || textOf(replay) != want+" done" {
		t.Fatalf("replay has %d events, the live stream had %d", len(replay), len(all))
	}
}

// TestRunsCrossReplicas: follow-up runs, cancellation and closing accepted
// by a replica without the agent reach the replica that has it.
func TestRunsCrossReplicas(t *testing.T) {
	url, schema := pgtest.Schema(t)
	front := startReplica(t, url, schema, false, nil)
	startReplica(t, url, schema, true, nil)

	res := front.call(t, http.MethodPost, "/v1/sessions", prompt("s-two", "r1", "m1", fakeharness.Step{Say: "first"}), "Accept", "text/event-stream")
	fs, ended := frames(t, res, nil)
	res.Body.Close()
	if !ended || textOf(fs) != "first" {
		t.Fatalf("first run: %+v", fs)
	}
	eventually(t, "the session to be idle", func() bool { return front.get(t, "/v1/sessions/s-two")["status"] == "idle" })

	// A second run: the command row is written here and consumed there.
	body := prompt("s-two", "r2", "m2", fakeharness.Step{Say: "second"})
	history := front.get(t, "/v1/sessions/s-two/messages")["messages"].([]any)
	body["messages"] = append(history, body["messages"].([]any)...)
	res = front.call(t, http.MethodPost, "/v1/sessions", body, "Accept", "text/event-stream")
	fs, ended = frames(t, res, nil)
	res.Body.Close()
	if !ended || textOf(fs) != "second" || fs[len(fs)-1].typ != "RUN_FINISHED" {
		t.Fatalf("second run: %+v", fs)
	}
	eventually(t, "the session to be idle", func() bool { return front.get(t, "/v1/sessions/s-two")["status"] == "idle" })

	// A third run hangs until it is cancelled from the front replica.
	body = prompt("s-two", "r3", "m3", fakeharness.Step{Say: "working"}, fakeharness.Step{Hang: true})
	history = front.get(t, "/v1/sessions/s-two/messages")["messages"].([]any)
	body["messages"] = append(history, body["messages"].([]any)...)
	res = front.call(t, http.MethodPost, "/v1/sessions", body, "Accept", "text/event-stream")
	if _, ended := frames(t, res, func(f frame) bool { return f.typ == "TEXT_MESSAGE_CONTENT" }); ended {
		t.Fatal("the third run ended before it could be cancelled")
	}
	cancel := front.call(t, http.MethodPost, "/v1/sessions/s-two/cancel", nil)
	cancel.Body.Close()
	if cancel.StatusCode != http.StatusOK && cancel.StatusCode != http.StatusAccepted {
		t.Fatalf("cancel answered %d", cancel.StatusCode)
	}
	fs, _ = frames(t, res, nil)
	res.Body.Close()
	last := fs[len(fs)-1]
	if outcome, _ := last.data["outcome"].(map[string]any); last.typ != "RUN_FINISHED" || outcome["type"] != "cancelled" {
		t.Fatalf("the cancelled run ended with %v", last.data)
	}

	// Closing from the front replica releases the agent on the other.
	del := front.call(t, http.MethodPost, "/v1/sessions/s-two/close", nil)
	del.Body.Close()
	eventually(t, "the session to close", func() bool { return front.get(t, "/v1/sessions/s-two")["status"] == "closed" })
}

// TestManyWritersOneFleetOrder: many sessions run at once on two replicas;
// each session's log is gapless, and a fleet subscriber sees every fleet
// event exactly once, in order.
func TestManyWritersOneFleetOrder(t *testing.T) {
	url, schema := pgtest.Schema(t)
	a := startReplica(t, url, schema, true, nil)
	b := startReplica(t, url, schema, true, nil)

	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, a.srv.URL+"/v1/events?afterSeq=0", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "text/event-stream")
	feed, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer feed.Body.Close()

	const sessions = 16
	var wg sync.WaitGroup
	for i := 0; i < sessions; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := []*replica{a, b}[i%2]
			id := fmt.Sprintf("s-many-%d", i)
			res := r.call(t, http.MethodPost, "/v1/sessions", prompt(id, "r1", "m1", fakeharness.Step{Say: "a b c d e f g h", Chunks: 8}), "Accept", "text/event-stream")
			defer res.Body.Close()
			fs, ended := frames(t, res, nil)
			if !ended || len(fs) == 0 || fs[len(fs)-1].typ != "RUN_FINISHED" {
				t.Errorf("%s: run did not finish: %d frames", id, len(fs))
				return
			}
			for j, f := range fs {
				if f.seq != fs[0].seq+int64(j) {
					t.Errorf("%s: frame %d has seq %d", id, j, f.seq)
					return
				}
			}
			del := r.call(t, http.MethodPost, "/v1/sessions/"+id+"/close", nil)
			del.Body.Close()
		}()
	}
	wg.Wait()
	for i := 0; i < sessions; i++ {
		id := fmt.Sprintf("s-many-%d", i)
		eventually(t, id+" to close", func() bool { return a.get(t, "/v1/sessions/"+id)["status"] == "closed" })
	}

	// The feed must deliver everything up to the head, once, in order.
	head := int64(a.get(t, "/v1/sessions?limit=1")["fleetSeq"].(float64))
	closed := map[string]bool{}
	next := int64(1)
	frames(t, feed, func(f frame) bool {
		seq := int64(f.data["seq"].(float64))
		if seq != next || f.seq != seq {
			t.Fatalf("fleet event has seq %d and id %d, want %d", seq, f.seq, next)
		}
		next++
		if f.data["status"] == "closed" {
			closed[f.data["sessionId"].(string)] = true
		}
		return seq >= head
	})
	if len(closed) != sessions {
		t.Fatalf("the feed reported %d sessions closed, want %d", len(closed), sessions)
	}
}

// TestCursorExpired: once a closed session's events are pruned, an old
// cursor gets 410 and a cold attach still works.
func TestCursorExpired(t *testing.T) {
	url, schema := pgtest.Schema(t)
	r := startReplica(t, url, schema, true, func(c *engine.Config) {
		c.EventRetention, c.PruneInterval = time.Millisecond, 50*time.Millisecond
	})
	res := r.call(t, http.MethodPost, "/v1/sessions", prompt("s-old", "r1", "m1", fakeharness.Step{Say: "hello"}), "Accept", "text/event-stream")
	fs, _ := frames(t, res, nil)
	res.Body.Close()
	del := r.call(t, http.MethodPost, "/v1/sessions/s-old/close", nil)
	del.Body.Close()

	var gone *http.Response
	eventually(t, "the cursor to expire", func() bool {
		gone = r.call(t, http.MethodGet, "/v1/sessions/s-old/events?afterSeq=1", nil, "Accept", "text/event-stream")
		if gone.StatusCode == http.StatusGone {
			return true
		}
		gone.Body.Close()
		return false
	})
	var problem struct {
		Error struct {
			Code    string         `json:"code"`
			Details map[string]any `json:"details"`
		} `json:"error"`
	}
	_ = json.NewDecoder(gone.Body).Decode(&problem)
	gone.Body.Close()
	pruned, _ := problem.Error.Details["prunedThroughSeq"].(float64)
	if last := fs[len(fs)-1].seq; problem.Error.Code != "CURSOR_EXPIRED" || int64(pruned) < last {
		t.Fatalf("410 carried %+v, the run ended at seq %d", problem, last)
	}
	// A cursor at the pruned mark is still good.
	res = r.call(t, http.MethodGet, fmt.Sprintf("/v1/sessions/s-old/events?afterSeq=%d", int64(pruned)), nil, "Accept", "text/event-stream")
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("a cursor at prunedThroughSeq answered %d", res.StatusCode)
	}

	// The conversation outlives the events.
	msgs := r.get(t, "/v1/sessions/s-old/messages")["messages"].([]any)
	if len(msgs) != 2 {
		t.Fatalf("messages after pruning: %v", msgs)
	}
	// A cold attach still opens; there is just nothing left to replay.
	res = r.call(t, http.MethodGet, "/v1/sessions/s-old/events", nil, "Accept", "text/event-stream")
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("cold attach after pruning answered %d", res.StatusCode)
	}
}

// TestRunNobodyPicksUp: a run accepted for a session whose agent's replica
// is gone fails with AGENT_LOST instead of waiting for ever.
func TestRunNobodyPicksUp(t *testing.T) {
	url, schema := pgtest.Schema(t)
	quick := func(c *engine.Config) { c.CancelGrace, c.StopTimeout = 50*time.Millisecond, 100*time.Millisecond }
	front := startReplica(t, url, schema, false, quick)
	agents := startReplica(t, url, schema, true, quick)

	res := front.call(t, http.MethodPost, "/v1/sessions", prompt("s-lost", "r1", "m1", fakeharness.Step{Say: "first"}), "Accept", "text/event-stream")
	frames(t, res, nil)
	res.Body.Close()
	eventually(t, "the session to be idle", func() bool { return front.get(t, "/v1/sessions/s-lost")["status"] == "idle" })
	agents.kill()

	body := prompt("s-lost", "r2", "m2", fakeharness.Step{Say: "second"})
	history := front.get(t, "/v1/sessions/s-lost/messages")["messages"].([]any)
	body["messages"] = append(history, body["messages"].([]any)...)
	res = front.call(t, http.MethodPost, "/v1/sessions", body, "Accept", "text/event-stream")
	fs, _ := frames(t, res, nil)
	res.Body.Close()
	if len(fs) == 0 || fs[len(fs)-1].typ != "RUN_ERROR" || fs[len(fs)-1].data["code"] != "AGENT_LOST" {
		t.Fatalf("the orphaned run ended with %+v", fs)
	}
	if s := front.get(t, "/v1/sessions/s-lost"); s["status"] != "error" {
		t.Fatalf("session status = %v", s["status"])
	}
}
