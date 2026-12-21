package blob

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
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
	if _, err := s.PresignUpload("a/b", "nothex", time.Minute); err == nil {
		t.Error("a hash that is none was signed for")
	}
	if _, err := s.PresignUpload("a/b", strings.Repeat("0", 64), 8*24*time.Hour); err == nil {
		t.Error("a URL was signed for longer than the scheme allows")
	}
	if _, _, err := s.PresignDownload("/a", Download{}, time.Minute); err == nil {
		t.Error("an absolute key was signed")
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

	if _, err := s.Size(context.Background(), key); !errors.Is(err, ErrNotFound) {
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
	up, err := s.PresignUpload(key, hex.EncodeToString(sum[:]), time.Minute)
	if err != nil {
		t.Fatal(err)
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
	if n, err := s.Size(context.Background(), key); err != nil || n != int64(len(body)) {
		t.Fatalf("size = %d, %v; want %d", n, err, len(body))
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
