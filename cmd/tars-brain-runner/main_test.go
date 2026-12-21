package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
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
)

type tarEntry struct {
	name     string
	typeflag byte
	body     string
	linkname string
	mode     int64
}

func writeTestTarGz(t *testing.T, dstPath string, entries []tarEntry) {
	t.Helper()
	f, err := os.Create(dstPath)
	if err != nil {
		t.Fatalf("create tar.gz: %v", err)
	}
	defer f.Close()

	gz := gzip.NewWriter(f)
	defer gz.Close()

	tw := tar.NewWriter(gz)
	defer tw.Close()

	for _, e := range entries {
		mode := e.mode
		if mode == 0 {
			if e.typeflag == tar.TypeDir {
				mode = 0o755
			} else {
				mode = 0o644
			}
		}
		hdr := &tar.Header{
			Name:     e.name,
			Mode:     mode,
			Size:     int64(len(e.body)),
			Typeflag: e.typeflag,
			Linkname: e.linkname,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write tar header %s: %v", e.name, err)
		}
		if e.typeflag == tar.TypeReg {
			if _, err := tw.Write([]byte(e.body)); err != nil {
				t.Fatalf("write tar body %s: %v", e.name, err)
			}
		}
	}
}

func TestSeedHomeFromTarball(t *testing.T) {
	tmp := t.TempDir()
	homeDir := filepath.Join(tmp, "home")
	oauthDir := filepath.Join(tmp, "oauth-seed")
	taskCfgDir := filepath.Join(tmp, "task-cfg")
	settingsSrc := filepath.Join(tmp, "settings.json")

	if err := os.MkdirAll(oauthDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(taskCfgDir, 0o755); err != nil {
		t.Fatal(err)
	}

	tarPath := filepath.Join(oauthDir, "oauth-seed.tar.gz")
	writeTestTarGz(t, tarPath, []tarEntry{
		{name: ".gemini/", typeflag: tar.TypeDir},
		{name: ".gemini/oauth_creds.json", typeflag: tar.TypeReg, body: `{"token":"secret"}`},
		// Stale personal config files in the OAuth bundle must be overwritten by task-cfg and bundled settings.
		{name: ".gemini/config/mcp_config.json", typeflag: tar.TypeReg, body: `{"stale":true}`},
		{name: ".gemini/GEMINI.md", typeflag: tar.TypeReg, body: "stale policy"},
		{name: ".gemini/antigravity-cli/settings.json", typeflag: tar.TypeReg, body: `{"agentMode":"auto"}`},
	})

	if err := os.WriteFile(filepath.Join(taskCfgDir, "POLICY.md"), []byte("# Strict MCP Policy"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(settingsSrc, []byte(`{"permissions":{"deny":["command(*)"]}}`), 0o444); err != nil {
		t.Fatal(err)
	}

	err := seedHome(seedConfig{
		HomeDir:       homeDir,
		OAuthSeedDir:  oauthDir,
		ProfileCfgDir: taskCfgDir,
		SettingsFile:  settingsSrc,
	})
	if err != nil {
		t.Fatalf("seedHome failed: %v", err)
	}

	assertFileContent(t, filepath.Join(homeDir, ".gemini/oauth_creds.json"), `{"token":"secret"}`)
	// MCP servers come in session/new alone, never from somebody's home.
	if _, err := os.Stat(filepath.Join(homeDir, ".gemini/config/mcp_config.json")); !os.IsNotExist(err) {
		t.Fatalf("the bundle's mcp_config.json was kept: %v", err)
	}
	assertFileContent(t, filepath.Join(homeDir, ".gemini/GEMINI.md"), "# Strict MCP Policy")
	assertJSONFileEqual(t, filepath.Join(homeDir, ".gemini/antigravity-cli/settings.json"), `{"permissions":{"deny":["command(*)"]}}`)

	mcpInfo, err := os.Stat(filepath.Join(homeDir, ".gemini/antigravity-cli/mcp"))
	if err != nil {
		t.Fatalf("stat mcp dir: %v", err)
	}
	if mcpInfo.Mode().Perm() != 0o500 {
		t.Fatalf("expected mcp dir perms 0500, got %o", mcpInfo.Mode().Perm())
	}
}

func TestSeedHomeFromPlainK8sSecretDir(t *testing.T) {
	tmp := t.TempDir()
	homeDir := filepath.Join(tmp, "home")
	oauthDir := filepath.Join(tmp, "oauth-seed")
	taskCfgDir := filepath.Join(tmp, "task-cfg")
	settingsSrc := filepath.Join(tmp, "settings.json")

	// Simulate Kubernetes atomic-writer Secret mount structure with ..data and ..2026_01_01
	dataDir := filepath.Join(oauthDir, "..2026_01_01_00_00_00")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "credentials.json"), []byte(`{"refresh":"abc"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..2026_01_01_00_00_00", filepath.Join(oauthDir, "..data")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("..data", "credentials.json"), filepath.Join(oauthDir, "credentials.json")); err != nil {
		t.Fatal(err)
	}

	if err := os.MkdirAll(taskCfgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(taskCfgDir, "POLICY.md"), []byte("policy"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(settingsSrc, []byte(`{}`), 0o444); err != nil {
		t.Fatal(err)
	}

	if err := seedHome(seedConfig{
		HomeDir:       homeDir,
		OAuthSeedDir:  oauthDir,
		ProfileCfgDir: taskCfgDir,
		SettingsFile:  settingsSrc,
	}); err != nil {
		t.Fatalf("seedHome failed: %v", err)
	}

	assertFileContent(t, filepath.Join(homeDir, "credentials.json"), `{"refresh":"abc"}`)
	if _, err := os.Stat(filepath.Join(homeDir, "..data")); !os.IsNotExist(err) {
		t.Fatalf("expected ..data not to be copied, got err=%v", err)
	}
}

func TestExtractTarGzRejectsTraversalAndEscapingSymlinks(t *testing.T) {
	cases := []struct {
		name  string
		entry tarEntry
	}{
		{
			name:  "relative traversal",
			entry: tarEntry{name: "../escape.txt", typeflag: tar.TypeReg, body: "bad"},
		},
		{
			name:  "absolute path",
			entry: tarEntry{name: "/etc/passwd", typeflag: tar.TypeReg, body: "bad"},
		},
		{
			name:  "escaping symlink",
			entry: tarEntry{name: "link", typeflag: tar.TypeSymlink, linkname: "../../outside"},
		},
		{
			name:  "absolute symlink",
			entry: tarEntry{name: "link", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			tarPath := filepath.Join(tmp, "bad.tar.gz")
			destDir := filepath.Join(tmp, "dest")
			if err := os.MkdirAll(destDir, 0o755); err != nil {
				t.Fatal(err)
			}
			writeTestTarGz(t, tarPath, []tarEntry{tc.entry})

			if err := extractTarGzSafely(tarPath, destDir, maxTarExtractBytes); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

// TestSeedHomeWithoutProfileConfig: a profile may bring nothing. The home
// then has the image's settings, and no policy, not even a bundled one.
func TestSeedHomeWithoutProfileConfig(t *testing.T) {
	tmp := t.TempDir()
	home := filepath.Join(tmp, "home")
	oauth := filepath.Join(tmp, "oauth")
	if err := os.MkdirAll(filepath.Join(oauth, ".gemini"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(oauth, ".gemini", "GEMINI.md"), []byte("somebody's own rules"), 0o644); err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(tmp, "settings.json")
	if err := os.WriteFile(base, []byte(`{"permissions":{"deny":["command(*)"]}}`), 0o444); err != nil {
		t.Fatal(err)
	}
	err := seedHome(seedConfig{
		HomeDir: home, OAuthSeedDir: oauth, SettingsFile: base,
		ProfileCfgDir: filepath.Join(tmp, "missing-profile-cfg"),
	})
	if err != nil {
		t.Fatal(err)
	}
	assertJSONFileEqual(t, seededSettingsPath(home), `{"permissions":{"deny":["command(*)"]}}`)
	if _, err := os.Stat(filepath.Join(home, ".gemini", "GEMINI.md")); !os.IsNotExist(err) {
		t.Fatalf("a policy from the OAuth bundle was kept: %v", err)
	}
}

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

	tarGz, err := packOAuthTarGz(homeDir)
	if err != nil {
		t.Fatalf("packOAuthTarGz failed: %v", err)
	}

	tarPath := filepath.Join(t.TempDir(), "oauth-seed.tar.gz")
	if err := os.WriteFile(tarPath, tarGz, 0o600); err != nil {
		t.Fatal(err)
	}

	destDir := t.TempDir()
	if err := extractTarGzSafely(tarPath, destDir, maxTarExtractBytes); err != nil {
		t.Fatalf("extractTarGzSafely failed: %v", err)
	}

	assertFileContent(t, filepath.Join(destDir, ".gemini/oauth_creds.json"), `{"refresh":"tok"}`)
	assertFileContent(t, filepath.Join(destDir, ".config/antigravity/state.json"), `{"user":"ok"}`)

	for _, excluded := range []string{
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

	if gotMethod != http.MethodPost {
		t.Fatalf("method = %s, want POST", gotMethod)
	}
	if gotPath != "/api/v1/namespaces/agent-orchestrator/secrets" {
		t.Fatalf("path = %s, want /api/v1/namespaces/agent-orchestrator/secrets", gotPath)
	}
	if gotAuth != "Bearer sa-token-123" {
		t.Fatalf("auth = %q, want Bearer sa-token-123", gotAuth)
	}
	if gotContentType != "application/json" {
		t.Fatalf("content-type = %q, want application/json", gotContentType)
	}
	if gotBody["type"] != "Opaque" {
		t.Fatalf("type = %v, want Opaque", gotBody["type"])
	}
	dataMap := gotBody["data"].(map[string]any)
	decoded, err := base64.StdEncoding.DecodeString(dataMap["oauth-seed.tar.gz"].(string))
	if err != nil {
		t.Fatalf("decode base64: %v", err)
	}
	if !bytes.Equal(decoded, payloadBytes) {
		t.Fatalf("decoded bytes = %q, want %q", decoded, payloadBytes)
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
		t.Fatalf("patch content-type = %q, want application/strategic-merge-patch+json", patchContentType)
	}
	dataMap := patchBody["data"].(map[string]any)
	decoded, err := base64.StdEncoding.DecodeString(dataMap["oauth-seed.tar.gz"].(string))
	if err != nil {
		t.Fatalf("decode patch base64: %v", err)
	}
	if !bytes.Equal(decoded, payloadBytes) {
		t.Fatalf("decoded patch bytes = %q, want %q", decoded, payloadBytes)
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
	if err == nil {
		t.Fatal("expected error on 403 Forbidden")
	}
	if !strings.Contains(err.Error(), "HTTP 403") {
		t.Fatalf("expected HTTP 403 in error, got %v", err)
	}
	if strings.Contains(err.Error(), secretToken) {
		t.Fatalf("error leaked bearer token: %v", err)
	}
}

func TestLoadK8sClientConfig(t *testing.T) {
	t.Run("in-cluster IPv6", func(t *testing.T) {
		saDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(saDir, "token"), []byte("tok-abc\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(saDir, "namespace"), []byte("agent-orchestrator\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(saDir, "ca.crt"), []byte("pem"), 0o600); err != nil {
			t.Fatal(err)
		}

		cfg, found, err := loadK8sClientConfig(func(k string) string {
			switch k {
			case "KUBERNETES_SERVICE_HOST":
				return "fd00::1"
			case "KUBERNETES_SERVICE_PORT":
				return "443"
			default:
				return ""
			}
		}, saDir)
		if err != nil || !found {
			t.Fatalf("got found=%v err=%v, want found=true err=nil", found, err)
		}
		if cfg.APIServer != "https://[fd00::1]:443" {
			t.Fatalf("APIServer = %q, want https://[fd00::1]:443", cfg.APIServer)
		}
		if cfg.BearerToken != "tok-abc" || cfg.DefaultNamespace != "agent-orchestrator" {
			t.Fatalf("unexpected cfg: %+v", cfg)
		}
	})

	t.Run("explicit env vars", func(t *testing.T) {
		cfg, found, err := loadK8sClientConfig(func(k string) string {
			switch k {
			case "KUBE_API_SERVER":
				return "https://127.0.0.1:6443/"
			case "KUBE_BEARER_TOKEN":
				return "explicit-tok"
			default:
				return ""
			}
		}, filepath.Join(t.TempDir(), "nonexistent"))
		if err != nil || !found {
			t.Fatalf("got found=%v err=%v", found, err)
		}
		if cfg.APIServer != "https://127.0.0.1:6443" || cfg.BearerToken != "explicit-tok" {
			t.Fatalf("unexpected cfg: %+v", cfg)
		}
	})

	t.Run("missing config", func(t *testing.T) {
		_, found, err := loadK8sClientConfig(func(string) string { return "" }, filepath.Join(t.TempDir(), "missing"))
		if err != nil || found {
			t.Fatalf("got found=%v err=%v, want found=false err=nil", found, err)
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

func TestCheckAgyVersion(t *testing.T) {
	for _, ok := range []string{"1.5.30", "1.6.1\n", "agy v2.0.0", "1.5.31-rc1", "1.10.0"} {
		if err := checkAgyVersion(ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "1.5.29", "1.4.99", "0.9.0", "latest", "1.5", "1.x.3"} {
		if err := checkAgyVersion(bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

// TestSeedHomeRefusesAnOldAgy: no home, and so no login, for a harness
// that would not keep to its deny rules.
func TestSeedHomeRefusesAnOldAgy(t *testing.T) {
	tmp := t.TempDir()
	old := filepath.Join(tmp, "agy")
	if err := os.WriteFile(old, []byte("#!/bin/sh\necho 1.5.29\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(tmp, "home")
	if err := seedHome(seedConfig{HomeDir: home, AgyBin: old}); err == nil {
		t.Fatal("an old agy was seeded a home")
	}
	if _, err := os.Stat(home); !os.IsNotExist(err) {
		t.Fatalf("a home was made all the same: %v", err)
	}
	if err := os.WriteFile(old, []byte("#!/bin/sh\necho 1.6.1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := seedHome(seedConfig{HomeDir: home, AgyBin: old}); err != nil {
		t.Fatal(err)
	}
}
