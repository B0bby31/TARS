package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/viewtoken"
)

// TestWatchKeys: when the key file changes, tokens signed with its new key
// are accepted without a restart, and a file that cannot be parsed leaves
// the keys in use alone.
func TestWatchKeys(t *testing.T) {
	pair := func() (*viewtoken.Signer, []byte) {
		private, public, err := viewtoken.Generate()
		if err != nil {
			t.Fatal(err)
		}
		key, _ := viewtoken.ParsePrivateKey(private)
		return viewtoken.NewSigner(key), public
	}
	accepts := func(v *viewtoken.Verifier, s *viewtoken.Signer) bool {
		token, _, _ := s.Sign(viewtoken.Claims{View: "v", Session: "s", Kind: "vnc", Sandbox: "x"}, time.Now(), time.Minute)
		_, err := v.Verify(token, time.Now())
		return err == nil
	}
	eventually := func(what string, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}
	replace := func(file string, content []byte) {
		t.Helper()
		next := file + ".next"
		if err := os.WriteFile(next, content, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(next, file); err != nil {
			t.Fatal(err)
		}
	}

	old, oldPublic := pair()
	next, nextPublic := pair()
	file := filepath.Join(t.TempDir(), "keys.pem")
	replace(file, oldPublic)
	raw, keys, err := readKeys(file)
	if err != nil {
		t.Fatal(err)
	}
	v := viewtoken.NewVerifier(keys...)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go watchKeys(ctx, file, raw, 5*time.Millisecond, v, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if !accepts(v, old) || accepts(v, next) {
		t.Fatal("at the start")
	}

	// Both keys while the signing key is being replaced, then the new one.
	replace(file, append(append([]byte(nil), oldPublic...), nextPublic...))
	eventually("the new key to be trusted", func() bool { return accepts(v, next) })
	if !accepts(v, old) {
		t.Fatal("the old key was dropped while it was still in the file")
	}
	replace(file, nextPublic)
	eventually("the old key to be dropped", func() bool { return !accepts(v, old) })

	replace(file, []byte("not a key"))
	time.Sleep(50 * time.Millisecond)
	if !accepts(v, next) {
		t.Fatal("a file that is no key file took the keys away")
	}
}
