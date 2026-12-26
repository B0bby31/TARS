package app_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/internal/hands"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/stream"
	"github.com/b0bby31/tars/internal/streamproxy"
	"github.com/b0bby31/tars/internal/viewtoken"
	"github.com/b0bby31/tars/pkg/api"
)

// viewsReplica is a replica with live views, a stream proxy that trusts
// its key, and one sandbox's Hands behind that proxy. The profile "watched"
// has a terminal and a screen.
func viewsReplica(t *testing.T) (*replica, *hands.Terminal) {
	t.Helper()
	private, public, err := viewtoken.Generate()
	if err != nil {
		t.Fatal(err)
	}
	key, _ := viewtoken.ParsePrivateKey(private)
	keys, _ := viewtoken.ParsePublicKeys(public)

	terminal := hands.NewTerminal()
	sandbox := httptest.NewServer((&hands.Views{Terminal: terminal}).Handler())
	proxy := httptest.NewServer((&streamproxy.Proxy{
		Verifier: viewtoken.NewVerifier(keys...),
		// What stands in for the cluster's DNS: one sandbox, by name.
		Dial: streamproxy.Upstream{Router: "ws" + strings.TrimPrefix(sandbox.URL, "http"), Namespace: "agent-sandboxes", Port: 8001}.Dial,
	}).Handler())

	profiles := testProfiles()
	for _, p := range profiles.StaticProfiles {
		if p.Name == engine.DefaultProfile {
			watched := p
			watched.Name = "watched"
			watched.Capabilities.Custom = map[string]any{"liveViews": []string{engine.ViewTerminal, engine.ViewVNC, "hologram"}}
			profiles.StaticProfiles = append(profiles.StaticProfiles, watched)
			break
		}
	}
	a := app.New(app.Config{
		Token: token, Profiles: profiles, Engine: fast(), Stream: stream.Options{Keepalive: 100 * time.Millisecond},
		Views: &app.Views{
			Signer: viewtoken.NewSigner(key), StreamURL: "ws" + strings.TrimPrefix(proxy.URL, "http") + "/",
			Sandbox: func(s *store.Session) string { return "sandbox-of-" + s.ID },
		},
	})
	a.Start()
	srv := httptest.NewServer(a.Handler)
	t.Cleanup(func() {
		proxy.CloseClientConnections()
		proxy.Close()
		sandbox.Close()
		srv.CloseClientConnections()
		srv.Close()
		a.Close()
	})
	return &replica{app: a, srv: srv}, terminal
}

func watchedPrompt(thread, run, msg string, steps ...fakeharness.Step) map[string]any {
	body := prompt(thread, run, msg, steps...)
	body["forwardedProps"] = map[string]any{"session": map[string]any{"profile": "watched"}}
	return body
}

func (r *replica) views(t *testing.T, thread string) []map[string]any {
	t.Helper()
	items, _ := r.get(t, "/v1/sessions/"+thread+"/views")["items"].([]any)
	out := make([]map[string]any, len(items))
	for i, item := range items {
		out[i] = item.(map[string]any)
	}
	return out
}

// TestLiveViews: a session whose profile has views shows them while it has
// a sandbox; a client is told of them without a credential, asks for a
// token, and watches through the stream proxy.
func TestLiveViews(t *testing.T) {
	r, terminal := viewsReplica(t)
	if got := r.get(t, "/v1/capabilities")["capabilities"].(map[string]any)["liveViews"].([]any); len(got) != 2 || got[0] != "vnc" || got[1] != "terminal_pty" {
		t.Fatalf("capabilities.liveViews = %v", got)
	}

	fs := r.stream(t, watchedPrompt("seen", "r1", "m1", fakeharness.Step{Say: "hi"}))
	var shown []map[string]any
	for i, f := range fs {
		if f.typ == "ACTIVITY_SNAPSHOT" && f.data["activityType"] == "live_view" {
			if i == 0 || fs[0].typ != "RUN_STARTED" {
				t.Fatalf("a view was shown before the run started: %v", fs[0])
			}
			shown = append(shown, f.data)
		}
	}
	// The kinds the deployment serves, of those the profile declares.
	views := r.views(t, "seen")
	if len(views) != 2 || len(shown) != 2 {
		t.Fatalf("views %v, shown %v", views, shown)
	}
	byKind := map[string]string{}
	for i, v := range views {
		if v["sessionId"] != "seen" || v["interactive"] != false || v["status"] != "active" || !strings.HasPrefix(v["viewId"].(string), "vw_") {
			t.Errorf("view %v", v)
		}
		byKind[v["kind"].(string)] = v["viewId"].(string)
		content := shown[i]["content"].(map[string]any)
		if content["viewId"] != v["viewId"] || content["kind"] != v["kind"] || content["status"] != "active" || len(content) != 3 || shown[i]["messageId"] != v["viewId"] {
			t.Errorf("the event for %v is %v", v, shown[i])
		}
	}
	if len(byKind) != 2 || byKind["vnc"] == "" || byKind["terminal_pty"] == "" {
		t.Fatalf("kinds: %v", byKind)
	}

	// The fleet is told.
	feed := r.call(t, http.MethodGet, "/v1/events?afterSeq=0", nil, "Accept", "text/event-stream")
	seen := map[string]bool{}
	frames(t, feed, func(f frame) bool {
		if f.typ == "view.updated" && f.data["sessionId"] == "seen" && f.data["status"] == "active" {
			seen[f.data["viewId"].(string)+"/"+f.data["kind"].(string)] = true
		}
		return len(seen) == 2
	})
	feed.Body.Close()
	if !seen[byKind["vnc"]+"/vnc"] || !seen[byKind["terminal_pty"]+"/terminal_pty"] {
		t.Fatalf("fleet events: %v", seen)
	}

	// A token, and with it the terminal.
	path := "/v1/sessions/seen/views/" + byKind["terminal_pty"] + "/token"
	res := r.call(t, http.MethodPost, path, nil)
	var minted api.LiveViewToken
	if err := json.NewDecoder(res.Body).Decode(&minted); err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	expires, err := time.Parse(time.RFC3339, minted.ExpiresAt)
	if res.StatusCode != http.StatusOK || res.Header.Get("Cache-Control") != "no-store" || minted.ViewID != byKind["terminal_pty"] || err != nil ||
		time.Until(expires) < 4*time.Minute || time.Until(expires) > 5*time.Minute+time.Second ||
		!strings.HasSuffix(minted.StreamURL, streamproxy.PathPrefix+minted.ViewID) || strings.Contains(minted.StreamURL, "//v1") ||
		strings.Contains(minted.StreamURL, minted.Token) || strings.Contains(minted.StreamURL, strings.TrimPrefix(r.srv.URL, "http://")) {
		t.Fatalf("token: %d %v %+v", res.StatusCode, res.Header, minted)
	}
	_, _ = terminal.Write([]byte("$ go test ./...\nok\n"))
	conn, hs, err := (&websocket.Dialer{Subprotocols: []string{streamproxy.Subprotocol, "bearer." + minted.Token}}).Dial(minted.StreamURL, nil)
	if err != nil {
		t.Fatalf("connect to the stream: %v (%v)", err, hs)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if typ, data, err := conn.ReadMessage(); err != nil || typ != websocket.TextMessage || !strings.Contains(string(data), `"resize"`) {
		t.Fatalf("first frame: %d %s %v", typ, data, err)
	}
	if typ, data, err := conn.ReadMessage(); err != nil || typ != websocket.BinaryMessage || string(data) != "$ go test ./...\r\nok\r\n" {
		t.Fatalf("terminal: %d %q %v", typ, data, err)
	}
	// A token is for its own view: the screen's does not open the terminal.
	res = r.call(t, http.MethodPost, "/v1/sessions/seen/views/"+byKind["vnc"]+"/token", nil)
	var screen api.LiveViewToken
	_ = json.NewDecoder(res.Body).Decode(&screen)
	res.Body.Close()
	if _, hs, err := (&websocket.Dialer{Subprotocols: []string{streamproxy.Subprotocol, "bearer." + screen.Token}}).Dial(minted.StreamURL, nil); err == nil || hs.StatusCode != http.StatusUnauthorized {
		t.Fatalf("another view's token: %v %v", hs, err)
	}

	// A second run does not show the views again; they have not changed.
	history, _ := r.get(t, "/v1/sessions/seen/messages")["messages"].([]any)
	again := watchedPrompt("seen", "r2", "m2", fakeharness.Step{Say: "again"})
	again["messages"] = append(history, again["messages"].([]any)...)
	for _, f := range r.stream(t, again) {
		if f.typ == "ACTIVITY_SNAPSHOT" {
			t.Errorf("shown again: %v", f.data)
		}
	}
	// Tokens are in no event and no GET.
	for _, path := range []string{"/v1/sessions/seen/events?afterSeq=0", "/v1/events?afterSeq=0"} {
		res := r.call(t, http.MethodGet, path, nil, "Accept", "text/event-stream")
		all, _ := frames(t, res, func(f frame) bool {
			return f.typ == "RUN_FINISHED" && f.data["runId"] == "r2" || f.typ == "run.updated" && f.data["runId"] == "r2" && f.data["status"] == "succeeded"
		})
		res.Body.Close()
		for _, f := range all {
			raw, _ := json.Marshal(f.data)
			if strings.Contains(string(raw), minted.Token) || strings.Contains(string(raw), "streamUrl") {
				t.Errorf("%s carries a credential: %s", path, raw)
			}
		}
	}

	// What does not exist, and who has no views.
	for path, want := range map[string]int{
		"/v1/sessions/seen/views/vw_nope/token":   http.StatusNotFound,
		"/v1/sessions/nobody/views/vw_nope/token": http.StatusNotFound,
	} {
		if res := r.call(t, http.MethodPost, path, nil); res.StatusCode != want {
			t.Errorf("POST %s answered %d", path, res.StatusCode)
		}
	}
	if res := r.call(t, http.MethodGet, "/v1/sessions/nobody/views", nil); res.StatusCode != http.StatusNotFound {
		t.Errorf("views of a missing session answered %d", res.StatusCode)
	}
	r.stream(t, prompt("plain", "r1", "m1", fakeharness.Step{Say: "hi"}))
	if got := r.views(t, "plain"); len(got) != 0 {
		t.Errorf("a profile without views has %v", got)
	}
	// Nothing to watch is an empty list, never null.
	if items, ok := r.get(t, "/v1/sessions/plain/views")["items"].([]any); !ok || items == nil {
		t.Errorf("the views of a session without any are %v", r.get(t, "/v1/sessions/plain/views"))
	}

	// Closed, the session has nothing to watch and gives no token.
	res = r.call(t, http.MethodPost, "/v1/sessions/seen/close", nil)
	res.Body.Close()
	if got := r.views(t, "seen"); len(got) != 0 {
		t.Errorf("a closed session has views: %v", got)
	}
	res = r.call(t, http.MethodPost, path, nil)
	var problem map[string]map[string]any
	_ = json.NewDecoder(res.Body).Decode(&problem)
	res.Body.Close()
	if res.StatusCode != http.StatusConflict || problem["error"]["code"] != api.CodeSessionClosed {
		t.Errorf("a token for a closed session: %d %v", res.StatusCode, problem)
	}
	feed = r.call(t, http.MethodGet, "/v1/events?afterSeq=0", nil, "Accept", "text/event-stream")
	closed := 0
	frames(t, feed, func(f frame) bool {
		if f.typ == "view.updated" && f.data["sessionId"] == "seen" && f.data["status"] == "closed" {
			closed++
		}
		return closed == 2
	})
	feed.Body.Close()
}

// TestLiveViewsAreOffByDefault: with no signing key there are no views.
func TestLiveViewsAreOffByDefault(t *testing.T) {
	r := memoryReplica(t, nil)
	if got := r.get(t, "/v1/capabilities")["capabilities"].(map[string]any)["liveViews"].([]any); len(got) != 0 {
		t.Fatalf("capabilities.liveViews = %v", got)
	}
	r.stream(t, prompt("plain", "r1", "m1", fakeharness.Step{Say: "hi"}))
	if res := r.call(t, http.MethodGet, "/v1/sessions/plain/views", nil); res.StatusCode != http.StatusNotImplemented {
		t.Errorf("views answered %d", res.StatusCode)
	}
	if res := r.call(t, http.MethodPost, "/v1/sessions/plain/views/vw_1/token", nil); res.StatusCode != http.StatusNotImplemented {
		t.Errorf("a token answered %d", res.StatusCode)
	}
}
