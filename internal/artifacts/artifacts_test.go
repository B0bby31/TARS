package artifacts

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/attach"
	"github.com/b0bby31/tars/internal/blob"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/store"
)

type fakeEngine struct {
	begun, completed int
	artifact         store.Artifact
}

func (e *fakeEngine) BeginArtifact(_ context.Context, sessionID string, in engine.NewArtifact) (*store.Artifact, error) {
	e.begun++
	e.artifact = store.Artifact{ID: "art_1", SessionID: sessionID, Name: in.Name, SizeBytes: in.SizeBytes, SHA256: in.SHA256, Status: store.ArtifactPending}
	return &e.artifact, nil
}

func (e *fakeEngine) PendingArtifact(context.Context, string, string) (*store.Artifact, error) {
	a := e.artifact
	return &a, nil
}

func (e *fakeEngine) CompleteArtifact(context.Context, string, string) (*store.Artifact, error) {
	e.completed++
	e.artifact.Status = store.ArtifactReady
	return &e.artifact, nil
}

type fakeBlobs struct {
	signErr error
	size    int64
	object  blob.Object
}

func (b *fakeBlobs) PresignUpload(key, _ string, size int64, _ time.Duration) (blob.Upload, error) {
	if b.signErr != nil {
		return blob.Upload{}, b.signErr
	}
	b.size = size
	return blob.Upload{Method: http.MethodPut, URL: "http://store/" + key}, nil
}

func (b *fakeBlobs) PresignDownload(string, blob.Download, time.Duration) (string, time.Time, error) {
	return "", time.Time{}, errors.New("not used")
}

func (b *fakeBlobs) Stat(context.Context, string) (blob.Object, error) { return b.object, nil }

func service(e *fakeEngine, b *fakeBlobs) http.Handler {
	s := &Service{Engine: e, Blobs: b, Caller: func(context.Context, *http.Request) (string, error) { return "ses_1", nil }}
	mux := http.NewServeMux()
	s.Register(mux)
	return mux
}

func post(h http.Handler, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
	return w
}

const sha = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

// TestBeginTakesNoSlotItCannotSignFor: a store that cannot sign is found
// out before the session spends one of its artifacts on the attempt.
func TestBeginTakesNoSlotItCannotSignFor(t *testing.T) {
	e, b := &fakeEngine{}, &fakeBlobs{signErr: errors.New("blob: the region is not set")}
	if w := post(service(e, b), BeginPath, `{"name":"a.txt","sizeBytes":7,"sha256":"`+sha+`"}`); w.Code != http.StatusInternalServerError {
		t.Fatalf("begin answered %d", w.Code)
	}
	if e.begun != 0 {
		t.Fatal("an artifact was begun that no upload could be signed for")
	}
	b.signErr = nil
	if w := post(service(e, b), BeginPath, `{"name":"a.txt","sizeBytes":7,"sha256":"`+sha+`"}`); w.Code != http.StatusOK || e.begun != 1 {
		t.Fatalf("begin answered %d, begun %d", w.Code, e.begun)
	}
	if b.size != 7 {
		t.Fatalf("the upload was signed for %d bytes, not the 7 announced", b.size)
	}
}

// TestCompleteHoldsTheUploadToItsHash: where the store says what it holds,
// it has to be what Hands announced.
func TestCompleteHoldsTheUploadToItsHash(t *testing.T) {
	e, b := &fakeEngine{}, &fakeBlobs{}
	h := service(e, b)
	post(h, BeginPath, `{"name":"a.txt","sizeBytes":7,"sha256":"`+sha+`"}`)

	b.object = blob.Object{Size: 7, SHA256: strings.Repeat("b", 64)}
	if w := post(h, "/internal/artifacts/art_1/complete", "{}"); w.Code != http.StatusConflict || e.completed != 0 {
		t.Fatalf("another hash: %d, completed %d", w.Code, e.completed)
	}
	b.object = blob.Object{Size: 8, SHA256: sha}
	if w := post(h, "/internal/artifacts/art_1/complete", "{}"); w.Code != http.StatusConflict || e.completed != 0 {
		t.Fatalf("another size: %d, completed %d", w.Code, e.completed)
	}
	b.object = blob.Object{Size: 7, SHA256: sha}
	if w := post(h, "/internal/artifacts/art_1/complete", "{}"); w.Code != http.StatusOK || e.completed != 1 {
		t.Fatalf("the announced upload: %d, completed %d", w.Code, e.completed)
	}
}

// TestCallerThatCannotBeChecked: an outage of what checks the caller is
// something to wait out, not a refusal.
func TestCallerThatCannotBeChecked(t *testing.T) {
	for err, want := range map[error]int{
		fmt.Errorf("token review: %w", attach.ErrUnavailable): http.StatusServiceUnavailable,
		errors.New("not a sandbox"):                           http.StatusUnauthorized,
	} {
		s := &Service{Engine: &fakeEngine{}, Blobs: &fakeBlobs{}, Caller: func(context.Context, *http.Request) (string, error) { return "", err }}
		mux := http.NewServeMux()
		s.Register(mux)
		w := post(mux, BeginPath, `{}`)
		if w.Code != want || (want == http.StatusServiceUnavailable) != (w.Header().Get("Retry-After") != "") {
			t.Errorf("%v: answered %d with Retry-After %q, want %d", err, w.Code, w.Header().Get("Retry-After"), want)
		}
	}
}
