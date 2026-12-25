package hands

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestPublishSendsTheSignedLength: the upload carries exactly the length
// that was signed, an empty file's included, and an upload signed for
// another length is not attempted.
func TestPublishSendsTheSignedLength(t *testing.T) {
	ws := t.TempDir()
	for name, content := range map[string]string{"empty.txt": "", "six.txt": "sixsix"} {
		if err := os.WriteFile(filepath.Join(ws, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("pod-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	signedLength := ""
	var puts []string
	var backend *httptest.Server
	backend = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			if len(r.TransferEncoding) > 0 || r.Header.Get("Content-Length") != signedLength {
				http.Error(w, "the length is not the signed one", http.StatusForbidden)
				return
			}
			puts = append(puts, string(body))
		case r.URL.Path == "/internal/artifacts":
			_ = json.NewEncoder(w).Encode(map[string]any{"artifactId": "art_1", "upload": map[string]any{
				"method": "PUT", "url": backend.URL + "/bucket/key", "headers": map[string]string{"content-length": signedLength},
			}})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"artifactId": "art_1", "downloadUrl": "/d"})
		}
	}))
	defer backend.Close()
	p := &Publisher{URL: backend.URL + "/internal/artifacts", TokenFile: tokenFile}

	signedLength = "0"
	if out, err := p.Publish(context.Background(), ws, "empty.txt", "", ""); err != nil || out.SizeBytes != 0 {
		t.Fatalf("an empty file: %+v, %v", out, err)
	}
	signedLength = "6"
	if _, err := p.Publish(context.Background(), ws, "six.txt", "", ""); err != nil {
		t.Fatalf("a file: %v", err)
	}
	if len(puts) != 2 || puts[0] != "" || puts[1] != "sixsix" {
		t.Fatalf("uploads: %q", puts)
	}
	signedLength = "5"
	if _, err := p.Publish(context.Background(), ws, "six.txt", "", ""); err == nil || !strings.Contains(err.Error(), "signed for 5 bytes") || len(puts) != 2 {
		t.Fatalf("an upload signed for another length: %v, %d uploads", err, len(puts))
	}
}

// TestPublishStaysInTheWorkspace: a link that leads out of the workspace is
// not followed, and one that stays inside is.
func TestPublishStaysInTheWorkspace(t *testing.T) {
	ws, outside := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(ws, "dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "dir", "file"), []byte("inside"), 0o644); err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{"out": filepath.Join(outside, "secret"), "outdir": outside, "in": filepath.Join("dir", "file")} {
		if err := os.Symlink(target, filepath.Join(ws, link)); err != nil {
			t.Fatal(err)
		}
	}
	asked := 0
	var uploaded string
	var backend *httptest.Server
	backend = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked++
		if r.Method == http.MethodPut {
			body, _ := io.ReadAll(r.Body)
			uploaded = string(body)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"artifactId": "art_1", "downloadUrl": "/d", "upload": map[string]any{"method": "PUT", "url": backend.URL + "/k"}})
	}))
	defer backend.Close()
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("pod-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	p := &Publisher{URL: backend.URL + "/internal/artifacts", TokenFile: tokenFile}
	for _, path := range []string{"out", "outdir/secret", filepath.Join(outside, "secret")} {
		if _, err := p.Publish(context.Background(), ws, path, "", ""); err == nil || asked != 0 {
			t.Fatalf("%s was published: %v", path, err)
		}
	}
	if out, err := p.Publish(context.Background(), ws, "in", "", ""); err != nil || uploaded != "inside" || out.Name != "file" {
		t.Fatalf("a link inside the workspace: %+v, %v (uploaded %q)", out, err, uploaded)
	}
}
