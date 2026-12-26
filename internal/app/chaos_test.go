package app_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/jackc/pgx/v5"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/internal/relay"
	"github.com/b0bby31/tars/internal/runtime/kube"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/postgres/pgtest"
	"github.com/b0bby31/tars/internal/stream"
)

// cluster is a deployment as the chaos tests need it: replicas that share
// a database and a Kubernetes API, sandbox pods whose relays reach the
// replicas through one address, and a way to end and restart each replica.
type cluster struct {
	t         *testing.T
	url       string
	schema    string
	client    kubernetes.Interface
	dyn       dynamic.Interface
	profiles  *kube.Profiles
	tune      func(*engine.Config)
	wrap      func(store.Store) store.Store
	attachURL string

	mu       sync.Mutex
	replicas []*member
	next     int
	front    int // the replica clients reach while it is up
	pods     map[string]*exec.Cmd
	// wires are the connections between relays and replicas that are up.
	wires []net.Conn

	// holdUp stops what relays send to replicas on its way, and holdDown
	// what replicas send to relays. What is held is delivered when the
	// hold ends, unless cut has ended its connection first: then it is
	// lost, as what a dying replica has not flushed is.
	holdUp, holdDown atomic.Bool
}

// member is one replica of a cluster.
type member struct {
	*replica
	internal *httptest.Server
	live     bool
}

const chaosSandboxes, chaosOwn = "agent-sandboxes", "agent-orchestrator"

var chaosClaims = schema.GroupVersionResource{Group: "extensions.agents.x-k8s.io", Version: "v1beta1", Resource: "sandboxclaims"}

// newCluster starts replicas and pods. The profile has no Hands, so a
// session is a harness and nothing else.
func newCluster(t *testing.T, replicas, pods int, tune func(*engine.Config), wrap func(store.Store) store.Store) *cluster {
	t.Helper()
	url, schemaName := pgtest.Schema(t)
	c := &cluster{t: t, url: url, schema: schemaName, tune: tune, wrap: wrap, pods: map[string]*exec.Cmd{}}
	poolsGVR := schema.GroupVersionResource{Group: "extensions.agents.x-k8s.io", Version: "v1beta1", Resource: "sandboxwarmpools"}
	profilesGVR := schema.GroupVersionResource{Group: "tars.io", Version: "v1alpha1", Resource: "agentprofiles"}
	object := func(apiVersion, kind, namespace, name string, spec map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": apiVersion, "kind": kind, "metadata": map[string]any{"name": name, "namespace": namespace}, "spec": spec,
		}}
	}
	c.dyn = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{chaosClaims: "SandboxClaimList", poolsGVR: "SandboxWarmPoolList", profilesGVR: "AgentProfileList"},
		object("tars.io/v1alpha1", "AgentProfile", chaosOwn, "default", map[string]any{
			"brain":   map[string]any{"harness": "fake", "image": "brain:1"},
			"hands":   map[string]any{"provider": "none"},
			"sandbox": map[string]any{"warmPool": "tars-default"},
		}),
		object("extensions.agents.x-k8s.io/v1beta1", "SandboxWarmPool", chaosSandboxes, "tars-default", map[string]any{}),
	)
	var objects []runtime.Object
	for i := 1; i <= pods; i++ {
		objects = append(objects, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pod-%d", i), Namespace: chaosSandboxes, UID: types.UID(fmt.Sprintf("uid-pod-%d", i)),
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox", Name: fmt.Sprintf("sb-%d", i), Controller: new(true)},
				}},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "brain"}}},
		})
	}
	client := fake.NewSimpleClientset(objects...)
	client.PrependReactor("create", "tokenreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
		review := action.(clienttesting.CreateAction).GetObject().(*authnv1.TokenReview)
		if pod, ok := strings.CutPrefix(review.Spec.Token, "brain-"); ok && review.Spec.Audiences[0] == kube.AudienceAttach {
			review.Status = authnv1.TokenReviewStatus{
				Authenticated: true, Audiences: []string{kube.AudienceAttach},
				User: authnv1.UserInfo{
					Username: "system:serviceaccount:" + chaosSandboxes + ":tars-sandbox",
					Extra: map[string]authnv1.ExtraValue{
						"authentication.kubernetes.io/pod-name": {pod}, "authentication.kubernetes.io/pod-uid": {"uid-" + pod},
					},
				},
			}
		}
		return true, review, nil
	})
	c.client = client

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c.profiles = kube.NewProfiles(c.dyn, chaosOwn, chaosSandboxes, 0)
	if err := c.profiles.Start(ctx, 10*time.Second); err != nil {
		t.Fatal(err)
	}

	// The Service in front of the replicas' internal port.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	c.attachURL = "ws://" + ln.Addr().String() + relay.AttachPath
	go c.serve(ln)

	for i := 0; i < replicas; i++ {
		c.replicas = append(c.replicas, c.start())
	}
	for i := 1; i <= pods; i++ {
		c.startPod(fmt.Sprintf("pod-%d", i))
	}
	t.Cleanup(func() {
		c.mu.Lock()
		pods := c.pods
		c.pods = map[string]*exec.Cmd{}
		c.mu.Unlock()
		for _, pod := range pods {
			_ = pod.Process.Kill()
			_ = pod.Wait()
		}
		for i := range c.replicas {
			c.end(i, false)
		}
	})

	// The sandbox controller: it binds each claim to a sandbox nobody has.
	go func() {
		taken := map[string]bool{}
		for ctx.Err() == nil {
			list, err := c.dyn.Resource(chaosClaims).Namespace(chaosSandboxes).List(ctx, metav1.ListOptions{})
			if err == nil {
				for i := range list.Items {
					claim := &list.Items[i]
					if bound, _, _ := unstructured.NestedString(claim.Object, "status", "sandbox", "name"); bound != "" {
						taken[bound] = true
						continue
					}
					for n := 1; n <= pods; n++ {
						if name := fmt.Sprintf("sb-%d", n); !taken[name] {
							taken[name] = true
							_ = unstructured.SetNestedField(claim.Object, name, "status", "sandbox", "name")
							_, _ = c.dyn.Resource(chaosClaims).Namespace(chaosSandboxes).Update(ctx, claim, metav1.UpdateOptions{})
							break
						}
					}
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	time.Sleep(300 * time.Millisecond) // the relays attach and wait, warm
	return c
}

// serve passes each connection on to the internal port of a live replica,
// in turn.
func (c *cluster) serve(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		c.mu.Lock()
		var target string
		for range c.replicas {
			m := c.replicas[c.next%len(c.replicas)]
			c.next++
			if m.live {
				target = m.internal.Listener.Addr().String()
				break
			}
		}
		c.mu.Unlock()
		if target == "" {
			conn.Close()
			continue
		}
		go func() {
			defer conn.Close()
			backend, err := net.Dial("tcp", target)
			if err != nil {
				return
			}
			defer backend.Close()
			c.mu.Lock()
			c.wires = append(c.wires, conn, backend)
			c.mu.Unlock()
			go func() {
				wire(backend, conn, &c.holdUp)
				backend.Close()
			}()
			wire(conn, backend, &c.holdDown)
		}()
	}
}

// wire copies from src to dst, keeping back what it has read while hold is
// set.
func wire(dst, src net.Conn, hold *atomic.Bool) {
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		for hold.Load() {
			time.Sleep(time.Millisecond)
		}
		if n > 0 {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// cut ends every connection between a relay and a replica, with whatever is
// held on them.
func (c *cluster) cut() {
	c.mu.Lock()
	wires := c.wires
	c.wires = nil
	c.mu.Unlock()
	for _, w := range wires {
		_ = w.Close()
	}
}

// start brings a replica up.
func (c *cluster) start() *member {
	c.t.Helper()
	cfg := fast()
	cfg.RelayGrace = 10 * time.Second
	if c.tune != nil {
		c.tune(&cfg)
	}
	var st store.Store = pgtest.OpenSchema(c.t, c.url, c.schema)
	if c.wrap != nil {
		st = c.wrap(st)
	}
	k := &kube.Runtime{Client: c.client, Dynamic: c.dyn, Namespace: chaosSandboxes, Sandboxes: c.profiles.Sandbox}
	a := app.New(app.Config{
		Token: token, Store: st, Engine: cfg, Profiles: c.profiles, Kube: k,
		Stream: stream.Options{Keepalive: 100 * time.Millisecond},
	})
	internal := httptest.NewServer(a.Internal)
	a.Start()
	srv := httptest.NewServer(a.Handler)
	return &member{replica: &replica{app: a, srv: srv}, internal: internal, live: true}
}

// end takes a replica down: as a crash, or as a shutdown.
func (c *cluster) end(i int, graceful bool) {
	c.mu.Lock()
	m := c.replicas[i]
	was := m.live
	m.live = false
	c.mu.Unlock()
	if !was {
		return
	}
	m.internal.Listener.Close() // no relay is taken in any more
	if graceful {
		m.app.Engine.Stop()
	} else {
		m.app.Engine.Abort()
	}
	m.srv.CloseClientConnections()
	m.srv.Close()
	m.internal.CloseClientConnections()
	m.internal.Close()
	m.app.Close()
}

// restart replaces a replica that was ended.
func (c *cluster) restart(i int) {
	m := c.start()
	c.mu.Lock()
	c.replicas[i] = m
	c.mu.Unlock()
}

func (c *cluster) startPod(name string) {
	c.t.Helper()
	self, err := os.Executable()
	if err != nil {
		c.t.Fatal(err)
	}
	pod := exec.Command(self, roleRelay, self, roleHarness)
	pod.Env = append(os.Environ(), "TARS_ATTACH_URL="+c.attachURL, "TARS_ATTACH_TOKEN=brain-"+name)
	pod.Stderr = os.Stderr
	if err := pod.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.pods[name] = pod
	c.mu.Unlock()
}

// killPod ends a pod's processes at once.
func (c *cluster) killPod(name string) {
	c.mu.Lock()
	pod := c.pods[name]
	delete(c.pods, name)
	c.mu.Unlock()
	if pod != nil {
		_ = pod.Process.Kill()
		_ = pod.Wait()
	}
}

// any returns a live replica.
func (c *cluster) any() *replica {
	c.mu.Lock()
	defer c.mu.Unlock()
	if m := c.replicas[c.front]; m.live {
		return m.replica
	}
	for _, m := range c.replicas {
		if m.live {
			return m.replica
		}
	}
	c.t.Fatal("no replica is up")
	return nil
}

// holder returns the index of the replica that holds the session's agent.
func (c *cluster) holder(session string) int {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		for i, m := range c.replicas {
			if m.live && m.app.Engine.Holds(session) {
				c.mu.Unlock()
				return i
			}
		}
		c.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("no replica holds session %s", session)
	return -1
}

// submit starts a run without following it.
func (c *cluster) submit(body map[string]any) {
	c.t.Helper()
	res := c.any().call(c.t, http.MethodPost, "/v1/sessions", body)
	defer res.Body.Close()
	if res.StatusCode != http.StatusAccepted && res.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(res.Body)
		c.t.Fatalf("POST /v1/sessions answered %d: %s", res.StatusCode, raw)
	}
}

// follow reads a session's events from the start until the run with the
// given id ends, from whichever replica is up, reconnecting as a client
// would. It fails the test unless the sequence numbers it sees are the
// integers from 1 on, each once.
func (c *cluster) follow(session, run string) []frame {
	c.t.Helper()
	var out []frame
	var last int64
	var current string
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		r := c.any()
		req, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/v1/sessions/%s/events?afterSeq=%d&compact=false", r.srv.URL, session, last), nil)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Accept", "text/event-stream")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if res.StatusCode != http.StatusOK {
			res.Body.Close()
			time.Sleep(50 * time.Millisecond)
			continue
		}
		done := false
		framesLoose(res, func(f frame) bool {
			if f.seq != last+1 {
				c.t.Fatalf("event %d followed %d: %s %v", f.seq, last, f.typ, f.data)
			}
			last = f.seq
			out = append(out, f)
			// RUN_ERROR names no run: it ends the one that started last.
			if f.typ == "RUN_STARTED" {
				current, _ = f.data["runId"].(string)
			}
			done = (f.typ == "RUN_FINISHED" || f.typ == "RUN_ERROR") && current == run
			return done
		})
		res.Body.Close()
		if done {
			return out
		}
	}
	c.t.Fatalf("run %s of session %s did not end; saw %d events, said %q", run, session, len(out), textOf(out))
	return nil
}

// framesLoose reads SSE frames until stop says so or the stream breaks,
// which under these tests it may at any byte.
func framesLoose(res *http.Response, stop func(frame) bool) {
	timer := time.AfterFunc(20*time.Second, func() { res.Body.Close() })
	defer timer.Stop()
	sc := bufio.NewScanner(res.Body)
	sc.Buffer(nil, 1<<20)
	var f frame
	whole := true
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "id: "):
			f.seq, _ = strconv.ParseInt(line[4:], 10, 64)
		case strings.HasPrefix(line, "data: "):
			whole = json.Unmarshal([]byte(line[6:]), &f.data) == nil
			f.typ, _ = f.data["type"].(string)
		case line == "":
			if f.data != nil && whole && f.seq > 0 && stop(f) {
				return
			}
			f, whole = frame{}, true
		}
	}
}

// counting is a script that says the numbers up to n, a pause between each.
func counting(n int, pause time.Duration) []fakeharness.Step {
	var steps []fakeharness.Step
	for i := 1; i <= n; i++ {
		steps = append(steps, fakeharness.Step{Say: fmt.Sprintf("%d ", i)}, fakeharness.Step{SleepMs: int(pause.Milliseconds())})
	}
	return steps
}

func counted(n int) string {
	var b strings.Builder
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&b, "%d ", i)
	}
	return b.String()
}

// terminals counts the terminal events of a run.
func terminals(fs []frame, run string) int {
	n, current := 0, ""
	for _, f := range fs {
		switch f.typ {
		case "RUN_STARTED":
			current, _ = f.data["runId"].(string)
		case "RUN_FINISHED", "RUN_ERROR":
			if current == run {
				n++
			}
		}
	}
	return n
}

// TestKillReplicaHoldingTheRelay: the replica translating for a session
// dies in the middle of a message. The harness keeps running, its relay
// reaches the other replica, and the client misses nothing.
func TestKillReplicaHoldingTheRelay(t *testing.T) {
	c := newCluster(t, 2, 1, nil, nil)
	c.submit(prompt("chaos-kill", "r1", "m1", counting(20, 100*time.Millisecond)...))
	holder := c.holder("chaos-kill")
	eventually(t, "the run to be under way", func() bool {
		return c.any().get(t, "/v1/sessions/chaos-kill")["status"] == "running"
	})
	time.Sleep(500 * time.Millisecond)
	c.end(holder, false)

	fs := c.follow("chaos-kill", "r1")
	if got := textOf(fs); got != counted(20) {
		t.Fatalf("the client read %q", got)
	}
	if last := fs[len(fs)-1]; last.typ != "RUN_FINISHED" || terminals(fs, "r1") != 1 {
		t.Fatalf("the run ended with %s; %d terminal events", last.typ, terminals(fs, "r1"))
	}
	if other := c.holder("chaos-kill"); other == holder {
		t.Fatal("the dead replica still holds the session")
	}

	// The session goes on with the same harness.
	history, _ := c.any().get(t, "/v1/sessions/chaos-kill/messages")["messages"].([]any)
	body := prompt("chaos-kill", "r2", "m2", fakeharness.Step{Say: "still here"})
	body["messages"] = append(history, body["messages"].([]any)...)
	c.submit(body)
	fs = c.follow("chaos-kill", "r2")
	if !strings.HasSuffix(textOf(fs), "still here") || terminals(fs, "r2") != 1 {
		t.Fatalf("the next run: %q", textOf(fs))
	}
}

// TestRollingRestart: every replica is shut down and replaced in turn while
// a run is under way.
func TestRollingRestart(t *testing.T) {
	c := newCluster(t, 2, 1, nil, nil)
	c.submit(prompt("chaos-roll", "r1", "m1", counting(40, 100*time.Millisecond)...))
	c.holder("chaos-roll")
	go func() {
		for i := 0; i < 2; i++ {
			time.Sleep(800 * time.Millisecond)
			c.end(i, true)
			time.Sleep(300 * time.Millisecond)
			c.restart(i)
		}
	}()
	fs := c.follow("chaos-roll", "r1")
	if got := textOf(fs); got != counted(40) {
		t.Fatalf("the client read %q", got)
	}
	if last := fs[len(fs)-1]; last.typ != "RUN_FINISHED" || terminals(fs, "r1") != 1 {
		t.Fatalf("the run ended with %s; %d terminal events", last.typ, terminals(fs, "r1"))
	}
	eventually(t, "the session to be idle", func() bool { return c.any().get(t, "/v1/sessions/chaos-roll")["status"] == "idle" })
}

// TestKillReplicaWhileAwaitingAnInterrupt: the replica holding a session
// that waits for an answer dies. The answer reaches the harness through
// the other one.
func TestKillReplicaWhileAwaitingAnInterrupt(t *testing.T) {
	c := newCluster(t, 2, 1, nil, nil)
	c.submit(prompt("chaos-ask", "r1", "m1", fakeharness.Step{Say: "before "}, ask("deploy", fakeharness.Step{Say: "deployed"})))
	fs := c.follow("chaos-ask", "r1")
	id := interruptIDs(t, fs)[0]
	c.end(c.holder("chaos-ask"), false)
	eventually(t, "the other replica to hold the session", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, m := range c.replicas {
			if m.live && m.app.Engine.Holds("chaos-ask") {
				return true
			}
		}
		return false
	})
	c.submit(c.any().resume(t, "chaos-ask", "r2", allow(id)))
	fs = c.follow("chaos-ask", "r2")
	if got := textOf(fs); got != "before deployed" || terminals(fs, "r2") != 1 {
		t.Fatalf("after the answer the client had read %q", got)
	}
}

// TestBrainDies: when the sandbox's processes die the run fails, at once if
// a new relay shows up for the session and otherwise when the wait for the
// old one is over.
func TestBrainDies(t *testing.T) {
	c := newCluster(t, 2, 2, func(cfg *engine.Config) { cfg.RelayGrace = time.Second }, nil)
	for _, tc := range []struct {
		session string
		restart bool
	}{{"chaos-dead", false}, {"chaos-restarted", true}} {
		c.submit(prompt(tc.session, "r1", "m1", fakeharness.Step{Say: "half a"}, fakeharness.Step{Hang: true}))
		c.holder(tc.session)
		eventually(t, "the run to say something", func() bool {
			return c.any().get(t, "/v1/sessions/"+tc.session)["status"] == "running"
		})
		pod, _ := c.any().get(t, "/v1/sessions/"+tc.session)["runtime"].(map[string]any)["sandboxPod"].(string)
		if pod == "" {
			t.Fatal("the session names no pod")
		}
		time.Sleep(200 * time.Millisecond)
		c.killPod(pod)
		if tc.restart {
			c.startPod(pod) // the container is restarted: a relay with no harness
		}
		fs := c.follow(tc.session, "r1")
		last := fs[len(fs)-1]
		if last.typ != "RUN_ERROR" || last.data["code"] != "AGENT_LOST" || terminals(fs, "r1") != 1 {
			t.Fatalf("%s: the run ended with %v", tc.session, last.data)
		}
		eventually(t, "the session to fail", func() bool { return c.any().get(t, "/v1/sessions/"+tc.session)["status"] == "error" })
	}
}

// TestKillReplicaServingTheClient: the replica a client streams from dies;
// the client reconnects to another with the last sequence number it saw.
func TestKillReplicaServingTheClient(t *testing.T) {
	c := newCluster(t, 2, 1, nil, nil)
	c.submit(prompt("chaos-client", "r1", "m1", counting(20, 100*time.Millisecond)...))
	holder := c.holder("chaos-client")
	c.mu.Lock()
	c.front = 1 - holder
	c.mu.Unlock()
	go func() {
		time.Sleep(700 * time.Millisecond)
		c.end(1-holder, false)
	}()
	fs := c.follow("chaos-client", "r1")
	if got := textOf(fs); got != counted(20) || terminals(fs, "r1") != 1 {
		t.Fatalf("the client read %q", got)
	}
	if c.holder("chaos-client") != holder {
		t.Fatal("the session changed hands though its replica never went away")
	}
}

// pausable is a store whose writes fail while it is paused, as they do
// when the database is away.
type pausable struct {
	store.Store
	paused *atomic.Bool
}

func (p pausable) WithSession(ctx context.Context, id string, fn func(store.SessionTx) error) error {
	if p.paused.Load() {
		return fmt.Errorf("the database is away")
	}
	return p.Store.WithSession(ctx, id, fn)
}

// TestDatabasePause: nothing can be written for a while in the middle of a
// run. What the harness says meanwhile waits in its relay and is written,
// once, when the database is back.
func TestDatabasePause(t *testing.T) {
	var paused atomic.Bool
	c := newCluster(t, 2, 1, nil, func(st store.Store) store.Store { return pausable{st, &paused} })
	c.submit(prompt("chaos-pause", "r1", "m1", counting(30, 100*time.Millisecond)...))
	c.holder("chaos-pause")
	go func() {
		time.Sleep(700 * time.Millisecond)
		paused.Store(true)
		time.Sleep(1500 * time.Millisecond)
		paused.Store(false)
	}()
	fs := c.follow("chaos-pause", "r1")
	if got := textOf(fs); got != counted(30) {
		t.Fatalf("the client read %q", got)
	}
	if last := fs[len(fs)-1]; last.typ != "RUN_FINISHED" || terminals(fs, "r1") != 1 {
		t.Fatalf("the run ended with %s; %d terminal events", last.typ, terminals(fs, "r1"))
	}
	eventually(t, "the session to be idle", func() bool { return c.any().get(t, "/v1/sessions/chaos-pause")["status"] == "idle" })
}

// TestListenerDrops: the connections the replicas listen for wake-ups on
// are cut again and again. Streams and workers fall back on looking.
func TestListenerDrops(t *testing.T) {
	c := newCluster(t, 2, 1, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn, err := pgx.Connect(ctx, c.url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	var cut atomic.Int64
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for ctx.Err() == nil {
			var n int64
			err := conn.QueryRow(ctx, `SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
				WHERE pid <> pg_backend_pid() AND query LIKE 'LISTEN %' AND query LIKE '%' || $1 || '%'`, c.schema).Scan(&n)
			if err == nil {
				cut.Add(n)
			}
			time.Sleep(150 * time.Millisecond)
		}
	}()
	c.submit(prompt("chaos-listen", "r1", "m1", counting(20, 100*time.Millisecond)...))
	fs := c.follow("chaos-listen", "r1")
	cancel()
	<-stopped
	if got := textOf(fs); got != counted(20) || terminals(fs, "r1") != 1 {
		t.Fatalf("the client read %q", got)
	}
	if cut.Load() == 0 {
		t.Fatal("no listening connection was ever cut")
	}
	// The session goes on.
	history, _ := c.any().get(t, "/v1/sessions/chaos-listen/messages")["messages"].([]any)
	body := prompt("chaos-listen", "r2", "m2", fakeharness.Step{Say: "last"})
	body["messages"] = append(history, body["messages"].([]any)...)
	c.submit(body)
	if fs := c.follow("chaos-listen", "r2"); !strings.HasSuffix(textOf(fs), "last") {
		t.Fatalf("the next run: %q", textOf(fs))
	}
}

// TestKillReplicaBeforeTheTurnIsStored: the replica that started a run dies
// before it stored anything of the turn: not even that the agent was
// prompted. Everything the agent did meanwhile, a question included, is in
// its relay. The next replica must start the turn again, get all of it, and
// put the question to the client instead of refusing it.
func TestKillReplicaBeforeTheTurnIsStored(t *testing.T) {
	c := newCluster(t, 2, 1, nil, nil)
	c.submit(prompt("chaos-early", "r1", "m1",
		fakeharness.Step{SleepMs: 700}, fakeharness.Step{Say: "before "}, ask("deploy", fakeharness.Step{Say: "deployed"})))
	holder := c.holder("chaos-early")
	eventually(t, "the run to be under way", func() bool {
		return c.any().get(t, "/v1/sessions/chaos-early")["status"] == "running"
	})
	// The agent has its prompt and has said nothing yet. From here on the
	// replica hears nothing of it, so it stores nothing of the turn.
	c.holdUp.Store(true)
	time.Sleep(1200 * time.Millisecond) // the agent speaks, asks, and waits
	c.end(holder, false)
	c.cut()
	c.holdUp.Store(false)

	fs := c.follow("chaos-early", "r1")
	if got := textOf(fs); got != "before " || terminals(fs, "r1") != 1 {
		t.Fatalf("before the question the client read %q; %d terminal events", got, terminals(fs, "r1"))
	}
	ids := interruptIDs(t, fs)
	if len(ids) != 1 {
		t.Fatalf("the run stopped at %d questions", len(ids))
	}
	if other := c.holder("chaos-early"); other == holder {
		t.Fatal("the dead replica still holds the session")
	}
	c.submit(c.any().resume(t, "chaos-early", "r2", allow(ids[0])))
	fs = c.follow("chaos-early", "r2")
	if got := textOf(fs); got != "before deployed" || terminals(fs, "r2") != 1 {
		t.Fatalf("after the answer the client had read %q", got)
	}
	eventually(t, "the session to be idle", func() bool { return c.any().get(t, "/v1/sessions/chaos-early")["status"] == "idle" })
}

// TestKillReplicaWhileTheHarnessStarts: the replica that claimed a sandbox
// dies in the middle of setting its harness up. The relay comes back to the
// other replica with a harness that is running and a session that has no
// link stored; that replica sets the harness up itself and the run goes on.
func TestKillReplicaWhileTheHarnessStarts(t *testing.T) {
	c := newCluster(t, 2, 1, nil, nil)
	// The warm relay dialled once, and the first connection goes to the
	// first replica. It hears nothing more of the relay: the harness's
	// answer to initialize does not reach it.
	c.holdUp.Store(true)
	c.submit(prompt("chaos-start", "r1", "m1", counting(5, 20*time.Millisecond)...))
	time.Sleep(700 * time.Millisecond) // claimed, started, initialize sent
	if status := c.any().get(t, "/v1/sessions/chaos-start")["status"]; status != "starting" {
		t.Fatalf("the session is %v while its harness cannot be heard", status)
	}
	c.end(0, false)
	c.cut()
	c.holdUp.Store(false)

	fs := c.follow("chaos-start", "r1")
	if got := textOf(fs); got != counted(5) || terminals(fs, "r1") != 1 {
		t.Fatalf("the client read %q; %d terminal events", got, terminals(fs, "r1"))
	}
	if last := fs[len(fs)-1]; last.typ != "RUN_FINISHED" {
		t.Fatalf("the run ended with %s %v", last.typ, last.data)
	}
	if c.holder("chaos-start") != 1 {
		t.Fatal("the session is not held by the replica that is left")
	}
}

// TestKillReplicaAfterAPartialCancel: a turn waits for two answers. The
// client gives one and abandons the other, which abandons the turn. The
// replica holding the agent gets as far as noting that the resuming run has
// begun, and dies with the answers still on their way. The next replica
// must tell the agent what the first meant to: that the turn is cancelled,
// not that the one question was allowed.
func TestKillReplicaAfterAPartialCancel(t *testing.T) {
	c := newCluster(t, 2, 1, func(cfg *engine.Config) {
		cfg.FlushInterval = 100 * time.Millisecond // both questions stop the run together
		cfg.CancelGrace = 30 * time.Second         // the run is not closed over the agent's head
	}, nil)
	inner := ask("migrate", fakeharness.Step{Say: "migrated"})
	outer := ask("deploy", fakeharness.Step{Say: "deployed"})
	outer.Permission.Meanwhile = []fakeharness.Step{inner}
	c.submit(prompt("chaos-partial", "r1", "m1", fakeharness.Step{Say: "before "}, outer))
	fs := c.follow("chaos-partial", "r1")
	ids := interruptIDs(t, fs)
	if len(ids) != 2 {
		t.Fatalf("the run stopped at %d questions, want both", len(ids))
	}
	holder := c.holder("chaos-partial")

	// Nothing the replica says reaches the relay any more.
	c.holdDown.Store(true)
	abandon := map[string]any{"interruptId": ids[1], "status": "cancelled"}
	c.submit(c.any().resume(t, "chaos-partial", "r2", allow(ids[0]), abandon))
	eventually(t, "the resuming run to start", func() bool {
		return c.any().get(t, "/v1/sessions/chaos-partial")["status"] == "running"
	})
	time.Sleep(600 * time.Millisecond) // the worker stores that the turn goes on
	c.end(holder, false)
	c.cut()
	c.holdDown.Store(false)

	fs = c.follow("chaos-partial", "r2")
	last := fs[len(fs)-1]
	outcome, _ := last.data["outcome"].(map[string]any)
	if last.typ != "RUN_FINISHED" || outcome["type"] != "cancelled" || terminals(fs, "r2") != 1 {
		t.Fatalf("the resuming run ended with %s %v", last.typ, last.data)
	}
	if got := textOf(fs); got != "before " {
		t.Fatalf("the agent went on after its turn was abandoned: the client read %q", got)
	}
	// The agent has ended its turn and takes the next.
	eventually(t, "the session to be idle", func() bool { return c.any().get(t, "/v1/sessions/chaos-partial")["status"] == "idle" })
	history, _ := c.any().get(t, "/v1/sessions/chaos-partial/messages")["messages"].([]any)
	body := prompt("chaos-partial", "r3", "m3", fakeharness.Step{Say: "still here"})
	body["messages"] = append(history, body["messages"].([]any)...)
	c.submit(body)
	if fs := c.follow("chaos-partial", "r3"); !strings.HasSuffix(textOf(fs), "still here") || terminals(fs, "r3") != 1 {
		t.Fatalf("the next run: %q", textOf(fs))
	}
}
