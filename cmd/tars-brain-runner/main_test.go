package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/b0bby31/tars/internal/harness"
)

func TestPackOAuthTarGzAndRoundTrip(t *testing.T) {
	homeDir := t.TempDir()
	files := map[string]string{
		".gemini/oauth_creds.json":              `{"refresh":"tok"}`,
		".config/antigravity/state.json":        `{"user":"ok"}`,
		".gemini/config/mcp_config.json":        `{"should":"skip"}`,
		".gemini/GEMINI.md":                     "should skip",
		".gemini/antigravity-cli/settings.json": `{"should":"skip"}`,
		".gemini/antigravity-cli/mcp/tool.json": `{"should":"skip"}`,
		".gemini/antigravity-cli/cli.log":       "log line",
		".gemini/config/rules/mine.md":          "should skip",
		".gemini/config/skills/mine/SKILL.md":   "should skip",
	}
	for rel, content := range files {
		full := filepath.Join(homeDir, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("not ours"), 0o600); err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{
		".gemini/current":  "oauth_creds.json",
		".gemini/absolute": outside,
		".gemini/relative": filepath.Join("..", "..", filepath.Base(filepath.Dir(outside)), "outside"),
		".gemini/self":     ".",
		".gemini/self2":    "self/../..",
	} {
		if err := os.Symlink(target, filepath.Join(homeDir, link)); err != nil {
			t.Fatal(err)
		}
	}

	tarGz, err := packOAuthTarGz(homeDir)
	if err != nil {
		t.Fatalf("packOAuthTarGz failed: %v", err)
	}

	tarPath := filepath.Join(t.TempDir(), "oauth-seed.tar.gz")
	if err := os.WriteFile(tarPath, tarGz, 0o600); err != nil {
		t.Fatal(err)
	}

	destDir := t.TempDir()
	if err := harness.ExtractTarGzSafely(tarPath, destDir, harness.MaxTarExtractBytes); err != nil {
		t.Fatalf("ExtractTarGzSafely failed: %v", err)
	}

	assertFileContent(t, filepath.Join(destDir, ".gemini/oauth_creds.json"), `{"refresh":"tok"}`)
	assertFileContent(t, filepath.Join(destDir, ".config/antigravity/state.json"), `{"user":"ok"}`)
	assertFileContent(t, filepath.Join(destDir, ".gemini/current"), `{"refresh":"tok"}`)

	for _, excluded := range []string{
		".gemini/absolute",
		".gemini/relative",
		".gemini/self2",
		".gemini/config/rules",
		".gemini/config/skills",
		".gemini/config/mcp_config.json",
		".gemini/GEMINI.md",
		".gemini/antigravity-cli/settings.json",
		".gemini/antigravity-cli/mcp/tool.json",
		".gemini/antigravity-cli/cli.log",
	} {
		if _, err := os.Stat(filepath.Join(destDir, excluded)); !os.IsNotExist(err) {
			t.Fatalf("expected excluded path %s not to be packed, got err=%v", excluded, err)
		}
	}
}

func TestPackOAuthTarGzRejectsEmpty(t *testing.T) {
	homeDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(homeDir, ".gemini"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := packOAuthTarGz(homeDir); err == nil {
		t.Fatal("expected error when no regular files exist under homeDir")
	}
}

func TestUpsertOAuthSecretCreatesNew(t *testing.T) {
	payloadBytes := []byte("fake-gzip-tar-bytes")
	var (
		gotMethod      string
		gotPath        string
		gotAuth        string
		gotContentType string
		gotBody        map[string]any
	)

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotContentType = r.Header.Get("Content-Type")
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"kind":"Secret"}`))
	}))
	defer srv.Close()

	err := upsertOAuthSecret(
		context.Background(),
		srv.Client(),
		srv.URL,
		"sa-token-123",
		"agent-orchestrator",
		"agy-oauth-bundle",
		payloadBytes,
	)
	if err != nil {
		t.Fatalf("upsertOAuthSecret failed: %v", err)
	}

	if gotMethod != http.MethodPost || gotPath != "/api/v1/namespaces/agent-orchestrator/secrets" ||
		gotAuth != "Bearer sa-token-123" || gotContentType != "application/json" || gotBody["type"] != "Opaque" {
		t.Fatalf("unexpected request: %s %s %s %s %v", gotMethod, gotPath, gotAuth, gotContentType, gotBody)
	}
	dataMap := gotBody["data"].(map[string]any)
	decoded, err := base64.StdEncoding.DecodeString(dataMap["oauth-seed.tar.gz"].(string))
	if err != nil || !bytes.Equal(decoded, payloadBytes) {
		t.Fatalf("decoded bytes = %q, %v", decoded, err)
	}
}

func TestUpsertOAuthSecretPatchesOnConflict(t *testing.T) {
	payloadBytes := []byte("updated-gzip-tar-bytes")
	var calls []string
	var patchContentType string
	var patchBody map[string]any

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.Method+" "+r.URL.Path)
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"reason":"AlreadyExists"}`))
			return
		}
		patchContentType = r.Header.Get("Content-Type")
		if err := json.NewDecoder(r.Body).Decode(&patchBody); err != nil {
			t.Fatalf("decode patch body: %v", err)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"kind":"Secret"}`))
	}))
	defer srv.Close()

	err := upsertOAuthSecret(
		context.Background(),
		srv.Client(),
		srv.URL,
		"sa-token-123",
		"agent-orchestrator",
		"agy-oauth-bundle",
		payloadBytes,
	)
	if err != nil {
		t.Fatalf("upsertOAuthSecret failed: %v", err)
	}

	wantCalls := []string{
		"POST /api/v1/namespaces/agent-orchestrator/secrets",
		"PATCH /api/v1/namespaces/agent-orchestrator/secrets/agy-oauth-bundle",
	}
	if !reflect.DeepEqual(calls, wantCalls) {
		t.Fatalf("calls = %v, want %v", calls, wantCalls)
	}
	if patchContentType != "application/strategic-merge-patch+json" {
		t.Fatalf("patch content-type = %q", patchContentType)
	}
	dataMap := patchBody["data"].(map[string]any)
	decoded, err := base64.StdEncoding.DecodeString(dataMap["oauth-seed.tar.gz"].(string))
	if err != nil || !bytes.Equal(decoded, payloadBytes) {
		t.Fatalf("decoded patch bytes = %q, %v", decoded, err)
	}
}

func TestUpsertOAuthSecretReturnsErrorOnForbidden(t *testing.T) {
	secretToken := "super-secret-bearer-token"
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"message":"secrets is forbidden"}`))
	}))
	defer srv.Close()

	err := upsertOAuthSecret(
		context.Background(),
		srv.Client(),
		srv.URL,
		secretToken,
		"agent-orchestrator",
		"agy-oauth-bundle",
		[]byte("payload"),
	)
	if err == nil || !strings.Contains(err.Error(), "HTTP 403") || strings.Contains(err.Error(), secretToken) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadK8sClientConfig(t *testing.T) {
	t.Run("in-cluster IPv6", func(t *testing.T) {
		saDir := t.TempDir()
		for name, content := range map[string]string{"token": "tok-abc\n", "namespace": "agent-orchestrator\n", "ca.crt": "pem"} {
			if err := os.WriteFile(filepath.Join(saDir, name), []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		cfg, found, err := loadK8sClientConfig(func(k string) string {
			switch k {
			case "KUBERNETES_SERVICE_HOST":
				return "fd00::1"
			case "KUBERNETES_SERVICE_PORT":
				return "443"
			}
			return ""
		}, saDir)
		if err != nil || !found || cfg.APIServer != "https://[fd00::1]:443" || cfg.BearerToken != "tok-abc" || cfg.DefaultNamespace != "agent-orchestrator" {
			t.Fatalf("got found=%v cfg=%+v err=%v", found, cfg, err)
		}
	})
	t.Run("explicit env vars", func(t *testing.T) {
		cfg, found, err := loadK8sClientConfig(func(k string) string {
			switch k {
			case "KUBE_API_SERVER":
				return "https://127.0.0.1:6443/"
			case "KUBE_BEARER_TOKEN":
				return "explicit-tok"
			}
			return ""
		}, filepath.Join(t.TempDir(), "nonexistent"))
		if err != nil || !found || cfg.APIServer != "https://127.0.0.1:6443" || cfg.BearerToken != "explicit-tok" {
			t.Fatalf("got found=%v cfg=%+v err=%v", found, cfg, err)
		}
	})
	t.Run("missing config", func(t *testing.T) {
		if _, found, err := loadK8sClientConfig(func(string) string { return "" }, filepath.Join(t.TempDir(), "missing")); err != nil || found {
			t.Fatalf("got found=%v err=%v", found, err)
		}
	})
	t.Run("missing explicit token errors", func(t *testing.T) {
		_, _, err := loadK8sClientConfig(func(k string) string {
			if k == "KUBE_API_SERVER" {
				return "https://127.0.0.1:6443"
			}
			return ""
		}, filepath.Join(t.TempDir(), "missing"))
		if err == nil {
			t.Fatal("expected error when KUBE_BEARER_TOKEN is missing")
		}
	})
}

func assertFileContent(t *testing.T, path, want string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if string(data) != want {
		t.Fatalf("%s content = %q, want %q", path, string(data), want)
	}
}
