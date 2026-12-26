package blob

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

// TestPresignMatchesTheDocumentedExample signs the request that Amazon's
// Signature Version 4 documentation works through for query signing.
func TestPresignMatchesTheDocumentedExample(t *testing.T) {
	s := &S3{
		Endpoint: "https://s3.amazonaws.com", Bucket: "examplebucket", Region: "us-east-1",
		AccessKeyID: "AKIAIOSFODNN7EXAMPLE", SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
		Now: func() time.Time { return time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC) },
	}
	got, expires, err := s.presign(http.MethodGet, s.Endpoint, "test.txt", nil, nil, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	want := "https://examplebucket.s3.amazonaws.com/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256" +
		"&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request" +
		"&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host" +
		"&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
	if got != want {
		t.Fatalf("signed URL:\n got %s\nwant %s", got, want)
	}
	if !expires.Equal(time.Date(2013, 5, 25, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("expires at %s", expires)
	}
}

func TestPresignRefusesWhatItCannotSign(t *testing.T) {
	s := &S3{Endpoint: "http://store:9000", Bucket: "b", Region: "r", AccessKeyID: "k", SecretKey: "s", PathStyle: true}
	if _, err := s.PresignUpload("a/b", "nothex", 1, time.Minute); err == nil {
		t.Error("a hash that is none was signed for")
	}
	if _, err := s.PresignUpload("a/b", strings.Repeat("0", 64), 1, 8*24*time.Hour); err == nil {
		t.Error("a URL was signed for longer than the scheme allows")
	}
	if _, _, err := s.PresignDownload("/a", Download{}, time.Minute); err == nil {
		t.Error("an absolute key was signed")
	}
	if _, err := s.PresignUpload("a/b", strings.Repeat("0", 64), -1, time.Minute); err == nil {
		t.Error("a negative size was signed for")
	}
	bad := *s
	bad.Endpoint = "store:9000/path"
	if err := bad.Validate(); err == nil {
		t.Error("an endpoint with no scheme passed")
	}
	u, _, err := s.PresignDownload("sessions/s 1/art", Download{Name: `re"port.txt`, MimeType: "text/plain"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(u, "http://store:9000/b/sessions/s%201/art?") || !strings.Contains(u, "response-content-disposition=attachment%3B%20filename%3D") {
		t.Errorf("download URL: %s", u)
	}
}

// TestPresignLeavesOutTheSchemesOwnPort: a client does not send :443 or :80
// in its Host header, so a signature over it would not match.
func TestPresignLeavesOutTheSchemesOwnPort(t *testing.T) {
	at := func(endpoint string) string {
		s := &S3{
			Endpoint: endpoint, Bucket: "examplebucket", Region: "us-east-1",
			AccessKeyID: "AKIAIOSFODNN7EXAMPLE", SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
			Now: func() time.Time { return time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC) },
		}
		u, _, err := s.presign(http.MethodGet, s.Endpoint, "test.txt", nil, nil, 24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return u
	}
	if got, want := at("https://s3.amazonaws.com:443"), at("https://s3.amazonaws.com"); got != want {
		t.Errorf("with :443:\n got %s\nwant %s", got, want)
	}
	if got, want := at("http://s3.amazonaws.com:80"), at("http://s3.amazonaws.com"); got != want {
		t.Errorf("with :80:\n got %s\nwant %s", got, want)
	}
	if got := at("https://s3.amazonaws.com:80"); !strings.HasPrefix(got, "https://examplebucket.s3.amazonaws.com:80/") {
		t.Errorf("another port was dropped: %s", got)
	}
}

// TestPresignUploadSignsTheLength: the length is among the signed headers,
// and another length makes another signature.
func TestPresignUploadSignsTheLength(t *testing.T) {
	s := &S3{Endpoint: "http://store:9000", Bucket: "b", Region: "r", AccessKeyID: "k", SecretKey: "s", PathStyle: true,
		Now: func() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) }}
	one, err := s.PresignUpload("a/b", strings.Repeat("0", 64), 100, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	other, _ := s.PresignUpload("a/b", strings.Repeat("0", 64), 101, time.Minute)
	if one.Headers["content-length"] != "100" || !strings.Contains(one.URL, "X-Amz-SignedHeaders=content-length%3Bhost%3Bx-amz-checksum-sha256") {
		t.Fatalf("upload: %+v", one)
	}
	if one.URL == other.URL {
		t.Fatal("two lengths, one signature")
	}
}

// TestStatReportsTheStoredChecksum: Stat asks the store for the checksum
// and reports it in hex.
func TestStatReportsTheStoredChecksum(t *testing.T) {
	sum := sha256.Sum256([]byte("content"))
	checksum := base64.StdEncoding.EncodeToString(sum[:])
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-amz-checksum-mode") != "ENABLED" || !strings.Contains(r.URL.Query().Get("X-Amz-SignedHeaders"), "x-amz-checksum-mode") {
			http.Error(w, "the checksum was not asked for", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Length", "7")
		w.Header().Set("x-amz-checksum-sha256", checksum)
	}))
	defer srv.Close()
	s := &S3{Endpoint: srv.URL, Bucket: "b", Region: "r", AccessKeyID: "k", SecretKey: "s", PathStyle: true}
	o, err := s.Stat(context.Background(), "a/b")
	if err != nil || o.Size != 7 || o.SHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("stat = %+v, %v", o, err)
	}
	checksum = "bm90IGEgaGFzaA=="
	if _, err := s.Stat(context.Background(), "a/b"); err == nil {
		t.Fatal("a checksum that is no SHA-256 was accepted")
	}
}

// TestAgainstAStore runs the three operations against a real S3-compatible
// store, when one is configured: TEST_S3_ENDPOINT, TEST_S3_BUCKET,
// TEST_S3_ACCESS_KEY_ID and TEST_S3_SECRET_KEY.
func TestAgainstAStore(t *testing.T) {
	endpoint := os.Getenv("TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("TEST_S3_ENDPOINT is not set; skipping the object store test")
	}
	s := &S3{
		Endpoint: endpoint, Bucket: os.Getenv("TEST_S3_BUCKET"), Region: "us-east-1",
		AccessKeyID: os.Getenv("TEST_S3_ACCESS_KEY_ID"), SecretKey: os.Getenv("TEST_S3_SECRET_KEY"), PathStyle: true,
	}
	body := []byte("an artifact, " + time.Now().Format(time.RFC3339Nano))
	sum := sha256.Sum256(body)
	key := "tests/" + hex.EncodeToString(sum[:8]) + "/file name.txt"

	if _, err := s.Stat(context.Background(), key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("size of an object not stored yet: %v", err)
	}
	put := func(content []byte, headers map[string]string, url string) int {
		req, _ := http.NewRequest(http.MethodPut, url, bytes.NewReader(content))
		for name, value := range headers {
			req.Header.Set(name, value)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		_, _ = io.Copy(io.Discard, res.Body)
		return res.StatusCode
	}
	up, err := s.PresignUpload(key, hex.EncodeToString(sum[:]), int64(len(body)), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	// The length is signed: an uploader that announced a small size with
	// the hash of something larger does not get the larger thing stored.
	longer := append(append([]byte(nil), body...), " and then some"...)
	longSum := sha256.Sum256(longer)
	short, err := s.PresignUpload(key, hex.EncodeToString(longSum[:]), int64(len(body)), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if code := put(longer, short.Headers, short.URL); code/100 == 2 {
		t.Fatalf("the store took an upload longer than the one signed for: %d", code)
	}
	if _, err := s.Stat(context.Background(), key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("after a refused upload: %v", err)
	}
	if code := put([]byte("something else"), up.Headers, up.URL); code/100 == 2 {
		t.Fatalf("the store took content with another hash: %d", code)
	}
	if code := put(body, nil, up.URL); code/100 == 2 {
		t.Fatalf("the store took an upload without the signed header: %d", code)
	}
	if code := put(body, up.Headers, up.URL); code != http.StatusOK {
		t.Fatalf("upload answered %d", code)
	}
	o, err := s.Stat(context.Background(), key)
	if err != nil || o.Size != int64(len(body)) {
		t.Fatalf("stat = %+v, %v; want %d bytes", o, err, len(body))
	}
	// Not every store keeps the checksum; one that reports it reports ours.
	if o.SHA256 == "" {
		t.Log("the store reports no SHA-256 for the object")
	} else if o.SHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("stored SHA-256 = %s", o.SHA256)
	}
	down, _, err := s.PresignDownload(key, Download{Name: "report.txt", MimeType: "text/plain"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.Get(down)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	got, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusOK || !bytes.Equal(got, body) {
		t.Fatalf("download answered %d %q", res.StatusCode, got)
	}
	if cd := res.Header.Get("Content-Disposition"); cd != "attachment; filename=report.txt" || res.Header.Get("Content-Type") != "text/plain" {
		t.Fatalf("download headers: %q %q", cd, res.Header.Get("Content-Type"))
	}
	// A signed URL is good for its object only.
	if res, err := http.Get(strings.Replace(down, "file%20name.txt", "other.txt", 1)); err == nil {
		res.Body.Close()
		if res.StatusCode/100 == 2 {
			t.Fatal("a URL signed for one object read another")
		}
	}
}
