package relay

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/b0bby31/tars/internal/harness"
)

func TestResolveWithRetries503AndStagesClaude(t *testing.T) {
	var credCalls, bundleCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer pod-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/internal/harness-credential":
			if credCalls.Add(1) == 1 {
				w.Header().Set("Retry-After", "0")
				http.Error(w, "wait", http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(harness.Credential{
				Harness: harness.NameClaude,
				Env:     map[string]string{"ANTHROPIC_API_KEY": "sk-test"},
				Files:   map[string][]byte{".claude/auth.json": []byte(`{"ok":true}`)},
			})
		case "/internal/session-bundle":
			bundleCalls.Add(1)
			_ = json.NewEncoder(w).Encode(harness.SessionBundle{
				Profile: "default",
				Policy:  "Use hands.",
				Skills:  []harness.BundleFile{{Path: "sec/SKILL.md", Content: []byte("# Sec")}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	home := t.TempDir()
	resolve := ResolveWith(ResolveConfig{
		CredentialURL: srv.URL + "/internal/harness-credential",
		BundleURL:     srv.URL + "/internal/session-bundle",
		Token:         func() (string, error) { return "pod-tok", nil },
		Stage: harness.StageConfig{
			HomeDir:   home,
			ClaudeBin: "/bin/claude-agent-acp",
			BaseEnv:   []string{"PATH=/usr/bin", "GEMINI_API_KEY=old", "TARS_ATTACH_TOKEN=secret"},
		},
	})
	cmd, env, err := resolve(context.Background(), Start{Harness: harness.NameClaude, Model: "claude-sonnet-4-6"})
	if err != nil {
		t.Fatal(err)
	}
	if credCalls.Load() != 2 || bundleCalls.Load() != 1 {
		t.Fatalf("calls: cred=%d bundle=%d", credCalls.Load(), bundleCalls.Load())
	}
	if !slices.Equal(cmd, []string{"/bin/claude-agent-acp"}) {
		t.Fatalf("cmd = %v", cmd)
	}
	if !slices.Equal(env, []string{"PATH=/usr/bin", "ANTHROPIC_API_KEY=sk-test"}) {
		t.Fatalf("env = %v", env)
	}
	data, err := os.ReadFile(filepath.Join(home, ".claude", "skills", "sec", "SKILL.md"))
	if err != nil || string(data) != "# Sec" {
		t.Fatalf("skill = %q, %v", data, err)
	}
}

func TestResolveWithFailsImmediatelyOnAuthRefusal(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			http.Error(w, "secret-leak-check", status)
		}))
		resolve := ResolveWith(ResolveConfig{
			CredentialURL: srv.URL,
			Token:         func() (string, error) { return "tok", nil },
			Stage:         harness.StageConfig{HomeDir: t.TempDir()},
		})
		_, _, err := resolve(context.Background(), Start{Harness: harness.NameClaude})
		srv.Close()
		if err == nil || calls.Load() != 1 {
			t.Fatalf("status %d: err=%v calls=%d", status, err, calls.Load())
		}
		if strings.Contains(err.Error(), "secret-leak-check") {
			t.Fatalf("status %d leaked response body: %v", status, err)
		}
	}
}

func TestRunnerWithResolveLaunchesDynamicHarness(t *testing.T) {
	binDir := t.TempDir()
	fakeAgy := filepath.Join(binDir, "agy")
	script := "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo 1.6.4; exit 0; fi\necho '{\"ok\":true}'\n"
	if err := os.WriteFile(fakeAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	settings := filepath.Join(binDir, "settings.json")
	if err := os.WriteFile(settings, []byte(`{"permissions":{"allow":["read_file(*)"],"deny":["command(*)"]}}`), 0o444); err != nil {
		t.Fatal(err)
	}

	gotPayload := make(chan string, 1)
	upgrader := websocket.Upgrader{}
	mux := http.NewServeMux()
	mux.HandleFunc("/internal/harness-credential", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(harness.Credential{Harness: harness.NameAgy, Env: map[string]string{"GEMINI_API_KEY": "gem"}})
	})
	mux.HandleFunc("/internal/session-bundle", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(harness.SessionBundle{Policy: "Be strict.", Capabilities: harness.Capabilities{WorkspaceRead: true}})
	})
	mux.HandleFunc(AttachPath, func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		// Read hello.
		_, raw, err := ws.ReadMessage()
		if err != nil {
			return
		}
		var hello Frame
		_ = json.Unmarshal(raw, &hello)
		zero := int64(0)
		_ = ws.WriteJSON(Frame{LastAckedSeq: &zero})
		_ = ws.WriteJSON(Frame{Start: &Start{Harness: harness.NameAgy}})
		for {
			_, raw, err := ws.ReadMessage()
			if err != nil {
				return
			}
			var f Frame
			_ = json.Unmarshal(raw, &f)
			if len(f.Payload) > 0 {
				gotPayload <- string(f.Payload)
				_ = ws.WriteJSON(Frame{Ack: &f.Seq})
				return
			}
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	home := t.TempDir()
	r := &Runner{
		URL:   "ws" + strings.TrimPrefix(srv.URL, "http") + AttachPath,
		Token: func() (string, error) { return "tok", nil },
		Dir:   t.TempDir(),
		Resolve: ResolveWith(ResolveConfig{
			CredentialURL: srv.URL + "/internal/harness-credential",
			BundleURL:     srv.URL + "/internal/session-bundle",
			Token:         func() (string, error) { return "tok", nil },
			Stage:         harness.StageConfig{HomeDir: home, BaseSettingsFile: settings, AgyBin: fakeAgy, BaseEnv: os.Environ()},
		}),
		Stderr: io.Discard,
		Linger: 500 * time.Millisecond,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()

	select {
	case msg := <-gotPayload:
		if msg != `{"ok":true}` {
			t.Fatalf("got payload %s", msg)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for dynamically launched harness output")
	}
	cancel()
	<-done
	if data, err := os.ReadFile(filepath.Join(home, ".gemini", "GEMINI.md")); err != nil || string(data) != "Be strict." {
		t.Fatalf("GEMINI.md = %q, %v", data, err)
	}
}
