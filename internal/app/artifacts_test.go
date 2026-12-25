package app_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/app"
	"github.com/b0bby31/tars/internal/artifacts"
	"github.com/b0bby31/tars/internal/blob"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/internal/hands"
	"github.com/b0bby31/tars/internal/stream"
)

// objectStore stands in for an S3-compatible store where none is
// configured. It holds an upload to what its URL was signed for, as a real
// store does: the key, the checksum and the length. Downloads it takes on
// trust.
func objectStore(t *testing.T) *blob.S3 {
	t.Helper()
	if endpoint := os.Getenv("TEST_S3_ENDPOINT"); endpoint != "" {
		return &blob.S3{
			Endpoint: endpoint, Bucket: os.Getenv("TEST_S3_BUCKET"), Region: "us-east-1",
			AccessKeyID: os.Getenv("TEST_S3_ACCESS_KEY_ID"), SecretKey: os.Getenv("TEST_S3_SECRET_KEY"), PathStyle: true,
		}
	}
	var mu sync.Mutex
	objects := map[string][]byte{}
	signer := blob.S3{Bucket: "artifacts", Region: "us-east-1", AccessKeyID: "test", SecretKey: "test", PathStyle: true}
	// signed says whether an upload is the one its URL was signed for: the
	// signature is made again from what was sent, and has to come out the same.
	signed := func(r *http.Request, body []byte) bool {
		q := r.URL.Query()
		at, err := time.Parse("20060102T150405Z", q.Get("X-Amz-Date"))
		sum, _ := base64.StdEncoding.DecodeString(r.Header.Get("x-amz-checksum-sha256"))
		ttl, _ := strconv.Atoi(q.Get("X-Amz-Expires"))
		if err != nil {
			return false
		}
		again := signer
		again.Endpoint, again.Now = "http://"+r.Host, func() time.Time { return at }
		up, err := again.PresignUpload(strings.TrimPrefix(r.URL.Path, "/artifacts/"), hex.EncodeToString(sum), int64(len(body)), time.Duration(ttl)*time.Second)
		if err != nil {
			return false
		}
		want, err := url.Parse(up.URL)
		return err == nil && want.Query().Get("X-Amz-Signature") == q.Get("X-Amz-Signature")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Query().Get("X-Amz-Signature") == "" {
			http.Error(w, "unsigned", http.StatusForbidden)
			return
		}
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			if !signed(r, body) {
				http.Error(w, "SignatureDoesNotMatch", http.StatusForbidden)
				return
			}
			sum := sha256.Sum256(body)
			if r.Header.Get("x-amz-checksum-sha256") != base64.StdEncoding.EncodeToString(sum[:]) {
				http.Error(w, "checksum mismatch", http.StatusBadRequest)
				return
			}
			objects[r.URL.Path] = body
		case http.MethodHead, http.MethodGet:
			body, ok := objects[r.URL.Path]
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", r.URL.Query().Get("response-content-type"))
			w.Header().Set("Content-Disposition", r.URL.Query().Get("response-content-disposition"))
			w.Header().Set("Content-Length", fmt.Sprint(len(body)))
			if r.Method == http.MethodGet {
				_, _ = w.Write(body)
			}
		default:
			http.Error(w, "no", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(srv.Close)
	s3 := signer
	s3.Endpoint = srv.URL
	return &s3
}

// artifactReplica is a replica that keeps artifacts. Hands is whoever
// presents "hands-<session>" on the internal port.
func artifactReplica(t *testing.T, tune func(*engine.Config)) (r *replica, internal string) {
	t.Helper()
	cfg := fast()
	if tune != nil {
		tune(&cfg)
	}
	a := app.New(app.Config{
		Token: token, Profiles: testProfiles(), Engine: cfg, Stream: stream.Options{Keepalive: 100 * time.Millisecond},
		Blobs: objectStore(t),
		ArtifactCaller: func(_ context.Context, req *http.Request) (string, error) {
			id, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer hands-")
			if !ok {
				return "", errors.New("not a sandbox")
			}
			return id, nil
		},
	})
	a.Start()
	srv, in := httptest.NewServer(a.Handler), httptest.NewServer(a.Internal)
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
		in.Close()
		a.Close()
	})
	return &replica{app: a, srv: srv}, in.URL
}

// handsOf is the Hands of a session: a workspace and a publisher.
func handsOf(t *testing.T, internal, session string) (workspace string, p *hands.Publisher) {
	t.Helper()
	workspace = t.TempDir()
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("hands-"+session+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return workspace, &hands.Publisher{URL: internal + artifacts.BeginPath, TokenFile: tokenFile}
}

func write(t *testing.T, dir, name string, content []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), content, 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestArtifacts: Hands publishes a file during a run; clients list it,
// are told of it, and download its bytes from the object store.
func TestArtifacts(t *testing.T) {
	r, internal := artifactReplica(t, nil)
	if caps := r.get(t, "/v1/capabilities")["capabilities"].(map[string]any); caps["artifacts"] != true {
		t.Fatalf("capabilities: %v", caps)
	}
	res := r.call(t, http.MethodPost, "/v1/sessions", prompt("art", "r1", "m1", fakeharness.Step{Say: "working"}, fakeharness.Step{SleepMs: 1500}))
	res.Body.Close()
	eventually(t, "the run to be under way", func() bool { return r.get(t, "/v1/sessions/art")["status"] == "running" })

	workspace, publisher := handsOf(t, internal, "art")
	report := bytes.Repeat([]byte("all good\n"), 2000)
	write(t, workspace, "report.html", report)
	published, err := publisher.Publish(context.Background(), workspace, "report.html", "", "")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(report)
	path := "/v1/sessions/art/artifacts/" + published.ArtifactID
	if published.DownloadURL != path || published.SizeBytes != int64(len(report)) || published.SHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("published %+v", published)
	}

	// Listed, with the run it came from.
	items, _ := r.get(t, "/v1/sessions/art/artifacts")["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("listed %v", items)
	}
	item := items[0].(map[string]any)
	for key, want := range map[string]any{
		"artifactId": published.ArtifactID, "sessionId": "art", "runId": "r1", "name": "report.html",
		"mimeType": "text/html", "sizeBytes": float64(len(report)), "sha256": published.SHA256, "downloadUrl": path,
	} {
		if item[key] != want {
			t.Errorf("artifact %s = %v, want %v", key, item[key], want)
		}
	}
	if _, err := time.Parse(time.RFC3339, item["createdAt"].(string)); err != nil {
		t.Errorf("createdAt: %v", err)
	}

	// Announced on the fleet feed.
	feed := r.call(t, http.MethodGet, "/v1/events?afterSeq=0", nil, "Accept", "text/event-stream")
	fs, _ := frames(t, feed, func(f frame) bool { return f.typ == "artifact.created" })
	feed.Body.Close()
	if last := fs[len(fs)-1]; last.typ != "artifact.created" || last.data["artifactId"] != published.ArtifactID ||
		last.data["runId"] != "r1" || last.data["name"] != "report.html" || last.data["mimeType"] != "text/html" || last.data["sessionId"] != "art" {
		t.Fatalf("fleet event: %v", last.data)
	}

	// Downloaded: by redirect, or by a URL asked for as JSON. Neither
	// answer may be cached, and HTML from a sandbox is not served as HTML.
	noFollow := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, _ := http.NewRequest(http.MethodGet, r.srv.URL+path, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	redirect, err := noFollow.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	redirect.Body.Close()
	if redirect.StatusCode != http.StatusFound || redirect.Header.Get("Cache-Control") != "no-store" || redirect.Header.Get("Location") == "" {
		t.Fatalf("download answered %d %v", redirect.StatusCode, redirect.Header)
	}
	for _, how := range []string{"?redirect=false", ""} {
		res := r.call(t, http.MethodGet, path+how, nil, "Accept", "application/json")
		var d map[string]any
		_ = json.NewDecoder(res.Body).Decode(&d)
		res.Body.Close()
		url, _ := d["presignedUrl"].(string)
		expires, err := time.Parse(time.RFC3339, fmt.Sprint(d["expiresAt"]))
		if res.StatusCode != http.StatusOK || res.Header.Get("Cache-Control") != "no-store" || d["artifactId"] != published.ArtifactID ||
			err != nil || time.Until(expires) <= 0 || time.Until(expires) > 10*time.Minute {
			t.Fatalf("download as JSON: %d %v", res.StatusCode, d)
		}
		got, err := http.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(got.Body)
		got.Body.Close()
		if got.StatusCode != http.StatusOK || !bytes.Equal(body, report) {
			t.Fatalf("the object store answered %d with %d bytes", got.StatusCode, len(body))
		}
		if ct, cd := got.Header.Get("Content-Type"), got.Header.Get("Content-Disposition"); !strings.HasPrefix(ct, "text/plain") || !strings.HasPrefix(cd, "attachment") || !strings.Contains(cd, "report.html") {
			t.Fatalf("served as %q, %q", ct, cd)
		}
	}
	if location := redirect.Header.Get("Location"); true {
		got, err := http.Get(location)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(got.Body)
		got.Body.Close()
		if !bytes.Equal(body, report) {
			t.Fatalf("the redirect led to %d bytes", len(body))
		}
	}

	// A second one, with a name and type of its own, comes first.
	write(t, workspace, "shot.bin", []byte{0x89, 'P', 'N', 'G'})
	second, err := publisher.Publish(context.Background(), workspace, "shot.bin", "screen shot.png", "image/png")
	if err != nil {
		t.Fatal(err)
	}
	page := r.get(t, "/v1/sessions/art/artifacts?limit=1")
	if items := page["items"].([]any); len(items) != 1 || items[0].(map[string]any)["artifactId"] != second.ArtifactID || page["nextCursor"] == nil {
		t.Fatalf("first page: %v", page)
	}
	rest := r.get(t, "/v1/sessions/art/artifacts?limit=1&cursor="+page["nextCursor"].(string))
	if items := rest["items"].([]any); len(items) != 1 || items[0].(map[string]any)["artifactId"] != published.ArtifactID || rest["nextCursor"] != nil {
		t.Fatalf("second page: %v", rest)
	}
}

// TestArtifactRefusals: what Hands may not do, and what clients do not see.
func TestArtifactRefusals(t *testing.T) {
	r, internal := artifactReplica(t, func(c *engine.Config) { c.MaxArtifacts, c.MaxArtifactBytes = 3, 1000 })
	r.stream(t, prompt("mine", "r1", "m1", fakeharness.Step{Say: "hi"}))
	r.stream(t, prompt("theirs", "r1", "m1", fakeharness.Step{Say: "hi"}))
	workspace, publisher := handsOf(t, internal, "mine")
	write(t, workspace, "a.txt", []byte("a"))

	post := func(as, path string, body any) (int, map[string]any, string) {
		t.Helper()
		raw, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPost, internal+path, bytes.NewReader(raw))
		if as != "" {
			req.Header.Set("Authorization", "Bearer "+as)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		text, _ := io.ReadAll(res.Body)
		var out map[string]any
		_ = json.Unmarshal(text, &out)
		return res.StatusCode, out, string(text)
	}
	sum := sha256.Sum256([]byte("a"))
	good := map[string]any{"name": "a.txt", "sizeBytes": 1, "sha256": hex.EncodeToString(sum[:])}
	with := func(key string, value any) map[string]any {
		out := map[string]any{}
		for k, v := range good {
			out[k] = v
		}
		out[key] = value
		return out
	}

	// Who is asking.
	for _, as := range []string{"", token, "brain-mine"} {
		if code, _, _ := post(as, artifacts.BeginPath, good); code != http.StatusUnauthorized {
			t.Errorf("begin as %q answered %d", as, code)
		}
	}
	if code, _, text := post("hands-nobody", artifacts.BeginPath, good); code != http.StatusNotFound {
		t.Errorf("begin for a session that is not there answered %d %s", code, text)
	}
	// What is asked.
	for name, body := range map[string]map[string]any{
		"a path as a name":   with("name", "../a.txt"),
		"no name":            with("name", " "),
		"a control char":     with("name", "a\nb"),
		"a hash that is not": with("sha256", "abc"),
		"an upper-case hash": with("sha256", strings.ToUpper(good["sha256"].(string))),
		"a negative size":    with("sizeBytes", -1),
		"no media type":      with("mimeType", "nonsense"),
	} {
		if code, _, text := post("hands-mine", artifacts.BeginPath, body); code != http.StatusUnprocessableEntity {
			t.Errorf("%s: answered %d %s", name, code, text)
		}
	}
	if code, _, _ := post("hands-mine", artifacts.BeginPath, with("sizeBytes", 1001)); code != http.StatusRequestEntityTooLarge {
		t.Errorf("an artifact over the limit answered %d", code)
	}

	// Begun and never uploaded: not confirmed, not listed, not downloadable.
	code, begun, text := post("hands-mine", artifacts.BeginPath, good)
	if code != http.StatusOK {
		t.Fatalf("begin answered %d %s", code, text)
	}
	id := begun["artifactId"].(string)
	if code, _, _ := post("hands-mine", artifacts.BeginPath+"/"+id+"/complete", nil); code != http.StatusConflict {
		t.Errorf("confirming with nothing uploaded answered %d", code)
	}
	if items := r.get(t, "/v1/sessions/mine/artifacts")["items"].([]any); len(items) != 0 {
		t.Errorf("an unconfirmed artifact is listed: %v", items)
	}
	if res := r.call(t, http.MethodGet, "/v1/sessions/mine/artifacts/"+id, nil); res.StatusCode != http.StatusNotFound {
		t.Errorf("an unconfirmed artifact answered %d", res.StatusCode)
	}
	// Another session can neither confirm nor see it.
	if code, _, _ := post("hands-theirs", artifacts.BeginPath+"/"+id+"/complete", nil); code != http.StatusNotFound {
		t.Errorf("confirming another session's artifact answered %d", code)
	}
	// An upload of another size than was announced is refused by the store:
	// the length is part of what the URL was signed for. Nothing is stored,
	// so there is nothing to confirm.
	wrong := sha256.Sum256([]byte("ab"))
	_, lied, _ := post("hands-mine", artifacts.BeginPath, map[string]any{"name": "b.txt", "sizeBytes": 1, "sha256": hex.EncodeToString(wrong[:])})
	upload := lied["upload"].(map[string]any)
	put, _ := http.NewRequest(http.MethodPut, upload["url"].(string), strings.NewReader("ab"))
	for name, value := range upload["headers"].(map[string]any) {
		put.Header.Set(name, value.(string))
	}
	if put, err := http.DefaultClient.Do(put); err != nil || put.StatusCode != http.StatusForbidden {
		t.Fatalf("an upload of 2 bytes to a URL signed for 1: %v %v", put, err)
	}
	if code, _, text := post("hands-mine", artifacts.BeginPath+"/"+lied["artifactId"].(string)+"/complete", nil); code != http.StatusConflict {
		t.Errorf("confirming an upload the store refused answered %d %s", code, text)
	}

	// One that works, confirmed twice: once announced.
	done, err := publisher.Publish(context.Background(), workspace, "a.txt", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if code, again, _ := post("hands-mine", artifacts.BeginPath+"/"+done.ArtifactID+"/complete", nil); code != http.StatusOK || again["downloadUrl"] != done.DownloadURL {
		t.Errorf("confirming again answered %d %v", code, again)
	}
	feed := r.call(t, http.MethodGet, "/v1/events?afterSeq=0", nil, "Accept", "text/event-stream")
	seen := 0
	frames(t, feed, func(f frame) bool {
		if f.typ == "artifact.created" {
			seen++
		}
		return f.seq >= int64(r.get(t, "/v1/sessions?limit=1")["fleetSeq"].(float64))
	})
	feed.Body.Close()
	if seen != 1 {
		t.Errorf("artifact.created was sent %d times", seen)
	}
	// Seen from its own session only.
	if res := r.call(t, http.MethodGet, "/v1/sessions/theirs/artifacts/"+done.ArtifactID, nil); res.StatusCode != http.StatusNotFound {
		t.Errorf("another session's artifact answered %d", res.StatusCode)
	}
	if res := r.call(t, http.MethodGet, "/v1/sessions/nobody/artifacts", nil); res.StatusCode != http.StatusNotFound {
		t.Errorf("artifacts of a missing session answered %d", res.StatusCode)
	}
	if res := r.call(t, http.MethodGet, "/v1/sessions/mine/artifacts/"+done.ArtifactID+"?redirect=maybe", nil); res.StatusCode != http.StatusUnprocessableEntity {
		t.Errorf("redirect=maybe answered %d", res.StatusCode)
	}

	// The session's count is full: three begun.
	if _, err := publisher.Publish(context.Background(), workspace, "a.txt", "", ""); err == nil || !strings.Contains(err.Error(), "429") {
		t.Errorf("a fourth artifact: %v", err)
	}
	// Outside the workspace there is nothing to publish.
	if _, err := publisher.Publish(context.Background(), workspace, "../a.txt", "", ""); err == nil {
		t.Error("a file outside the workspace was published")
	}
	if _, err := publisher.Publish(context.Background(), workspace, ".", "", ""); err == nil {
		t.Error("a directory was published")
	}
	// A session that is over keeps what it has and takes nothing new.
	res := r.call(t, http.MethodPost, "/v1/sessions/theirs/close", nil)
	res.Body.Close()
	if code, _, _ := post("hands-theirs", artifacts.BeginPath, good); code != http.StatusConflict {
		t.Errorf("begin on a closed session answered %d", code)
	}
}

// TestArtifactsAreOffWithoutAStore: no object store, no capability.
func TestArtifactsAreOffWithoutAStore(t *testing.T) {
	r := memoryReplica(t, nil)
	if caps := r.get(t, "/v1/capabilities")["capabilities"].(map[string]any); caps["artifacts"] != false {
		t.Fatalf("capabilities: %v", caps)
	}
	r.stream(t, prompt("plain", "r1", "m1", fakeharness.Step{Say: "hi"}))
	for _, path := range []string{"/v1/sessions/plain/artifacts", "/v1/sessions/plain/artifacts/art_1"} {
		if res := r.call(t, http.MethodGet, path, nil); res.StatusCode != http.StatusNotImplemented {
			t.Errorf("GET %s answered %d", path, res.StatusCode)
		}
	}
	res, err := http.Post(httptest.NewServer(r.app.Internal).URL+artifacts.BeginPath, "application/json", strings.NewReader("{}"))
	if err != nil || res.StatusCode != http.StatusNotFound {
		t.Errorf("the internal port offers artifacts with no store: %v %v", res, err)
	}
}
