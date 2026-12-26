package acplink_test

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/acplink"
)

// TestAgainstAgy opens a link to a real agy, without a login. It runs when
// TEST_AGY_BIN names the binary. The handshake gets as far as a harness
// without credentials lets it: initialize is understood, the request for a
// session, under the string id the link uses, is refused for want of a
// login, and that is the error the session would fail to start with.
func TestAgainstAgy(t *testing.T) {
	bin := os.Getenv("TEST_AGY_BIN")
	if bin == "" {
		t.Skip("TEST_AGY_BIN is not set")
	}
	home := t.TempDir()
	cmd := exec.Command(bin, "acp", "--disable-telemetry")
	cmd.Dir = t.TempDir()
	cmd.Env = []string{"HOME=" + home, "PATH=" + os.Getenv("PATH"), "AGY_CLI_DISABLE_AUTO_UPDATE=true"}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err = acplink.Open(ctx, acp.NewLineTransport(stdout, stdin, nil), acplink.Setup{Cwd: cmd.Dir, ClientVersion: "test"})
	if err == nil {
		t.Fatal("agy gave a session without a login")
	}
	if !strings.HasPrefix(err.Error(), "session/new:") || !strings.Contains(err.Error(), "Authentication required") {
		t.Fatalf("the handshake failed with: %v", err)
	}
}
