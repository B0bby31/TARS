package broker

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/b0bby31/tars/internal/harness"
)

const (
	defaultOAuthStartTimeout    = 15 * time.Second
	defaultOAuthCompleteTimeout = 30 * time.Second
	maxOAuthOutputBytes         = 256 << 10
)

var (
	ansiEscapeRE = regexp.MustCompile(`\x1b\[[0-9;?]*[ -/]*[@-~]`)
	authURLRE    = regexp.MustCompile(`https://[^\s"'<>]+`)
	claudeOATRE  = regexp.MustCompile(`sk-ant-oat[A-Za-z0-9_-]+`)
)

// CLIOAuthConfig configures a subprocess-backed interactive OAuth driver.
type CLIOAuthConfig struct {
	Harness         string
	Command         []string
	Env             []string
	StartTimeout    time.Duration
	CompleteTimeout time.Duration
	Instructions    string
	CallbackClient  *http.Client
}

// DefaultClaudeOAuthDriver returns the OAuthDriver for claude, honoring
// TARS_CLAUDE_LOGIN_CMD when set (whitespace-separated command and args).
func DefaultClaudeOAuthDriver(claudeBin string, baseEnv []string) OAuthDriver {
	cmd := splitEnvCmd(os.Getenv("TARS_CLAUDE_LOGIN_CMD"))
	if len(cmd) == 0 {
		if claudeBin == "" {
			claudeBin = "/usr/local/bin/claude"
		}
		cmd = []string{claudeBin, "setup-token"}
	}
	return NewCLIOAuthDriver(CLIOAuthConfig{
		Harness:      harness.NameClaude,
		Command:      cmd,
		Env:          baseEnv,
		Instructions: "Open authUrl in a browser, complete sign-in, and submit the verification code or redirect callbackUrl.",
	})
}

// DefaultAgyOAuthDriver returns the OAuthDriver for agy, honoring
// TARS_AGY_LOGIN_CMD when set (whitespace-separated command and args).
func DefaultAgyOAuthDriver(agyBin string, baseEnv []string) OAuthDriver {
	cmd := splitEnvCmd(os.Getenv("TARS_AGY_LOGIN_CMD"))
	if len(cmd) == 0 {
		if agyBin == "" {
			agyBin = harness.DefaultAgyBin
		}
		cmd = []string{agyBin}
	}
	return NewCLIOAuthDriver(CLIOAuthConfig{
		Harness:      harness.NameAgy,
		Command:      cmd,
		Env:          baseEnv,
		Instructions: "Open authUrl in a browser, complete sign-in, and submit the redirect callbackUrl or verification code.",
	})
}

// NewCLIOAuthDriver constructs an OAuthDriver backed by a headless CLI process.
func NewCLIOAuthDriver(cfg CLIOAuthConfig) OAuthDriver {
	return &cliOAuthDriver{cfg: cfg}
}

type cliOAuthDriver struct {
	cfg CLIOAuthConfig
}

func (d *cliOAuthDriver) Start(ctx context.Context, homeDir, _ string) (*OAuthSession, error) {
	if len(d.cfg.Command) == 0 || d.cfg.Command[0] == "" {
		return nil, fmt.Errorf("%s oauth command is empty", d.cfg.Harness)
	}
	startTimeout := d.cfg.StartTimeout
	if startTimeout <= 0 {
		startTimeout = defaultOAuthStartTimeout
	}
	completeTimeout := d.cfg.CompleteTimeout
	if completeTimeout <= 0 {
		completeTimeout = defaultOAuthCompleteTimeout
	}

	baseEnv := d.cfg.Env
	if baseEnv == nil {
		baseEnv = os.Environ()
	}

	cmd := exec.Command(d.cfg.Command[0], d.cfg.Command[1:]...)
	cmd.Dir = homeDir
	cmd.Env = harness.SanitizeEnv(baseEnv, map[string]string{
		"HOME":       homeDir,
		"BROWSER":    "true",
		"NO_BROWSER": "1",
	})
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("open oauth stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("open oauth stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("open oauth stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		_ = stderr.Close()
		return nil, fmt.Errorf("start %s login command: %w", d.cfg.Harness, err)
	}

	capture := newOutputCapture(maxOAuthOutputBytes)
	var readWG sync.WaitGroup
	readWG.Add(2)
	go func() {
		defer readWG.Done()
		capture.readFrom(stdout)
	}()
	go func() {
		defer readWG.Done()
		capture.readFrom(stderr)
	}()

	waitDone := make(chan error, 1)
	go func() {
		readWG.Wait()
		waitDone <- cmd.Wait()
	}()

	var closeOnce sync.Once
	closeProc := func() error {
		closeOnce.Do(func() {
			_ = stdin.Close()
			killProcessGroup(cmd)
			select {
			case <-waitDone:
			case <-time.After(3 * time.Second):
			}
		})
		return nil
	}

	startCtx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()

	authURL, err := capture.waitForAuthURL(startCtx, waitDone)
	if err != nil {
		_ = closeProc()
		return nil, &AuthError{
			Message: fmt.Sprintf("%s login did not emit an authorization URL", d.cfg.Harness),
			Err:     err,
		}
	}

	loopbackPort, loopbackPath := parseLoopbackRedirect(authURL)
	client := d.cfg.CallbackClient
	if client == nil {
		client = &http.Client{
			Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}

	var completed bool
	var mu sync.Mutex

	completeFn := func(completeCtx context.Context, code, callbackURL string) (*harness.Credential, error) {
		mu.Lock()
		if completed {
			mu.Unlock()
			return nil, ErrLoginExpired
		}
		completed = true
		mu.Unlock()

		completeCtx, cancelComplete := context.WithTimeout(completeCtx, completeTimeout)
		defer cancelComplete()

		code = strings.TrimSpace(code)
		callbackURL = strings.TrimSpace(callbackURL)

		replayed := false
		if callbackURL != "" && loopbackPort > 0 {
			if err := replayLoopbackCallback(completeCtx, client, loopbackPort, loopbackPath, callbackURL); err != nil {
				_ = closeProc()
				return nil, err
			}
			replayed = true
		}

		if !replayed {
			stdinCode := code
			if stdinCode == "" && callbackURL != "" {
				if u, err := url.Parse(callbackURL); err == nil {
					stdinCode = strings.TrimSpace(u.Query().Get("code"))
				}
			}
			if stdinCode == "" {
				_ = closeProc()
				return nil, &BadRequestError{Message: "code or callbackUrl is required to complete login"}
			}
			_, _ = io.WriteString(stdin, stdinCode+"\n")
			_ = stdin.Close()
		}

		select {
		case waitErr := <-waitDone:
			cred, extractErr := extractOAuthCredential(d.cfg.Harness, homeDir, capture.text())
			if extractErr != nil {
				if waitErr != nil {
					return nil, &AuthError{
						Message: fmt.Sprintf("%s login failed", d.cfg.Harness),
						Err:     waitErr,
					}
				}
				return nil, extractErr
			}
			return cred, nil
		case <-completeCtx.Done():
			_ = closeProc()
			return nil, &AuthError{
				Message: fmt.Sprintf("%s login timed out waiting for completion", d.cfg.Harness),
				Err:     completeCtx.Err(),
			}
		}
	}

	return &OAuthSession{
		AuthURL:      authURL,
		Instructions: d.cfg.Instructions,
		Complete:     completeFn,
		Close:        closeProc,
	}, nil
}

// replayLoopbackCallback sends ONLY the Path and RawQuery from user-supplied
// callbackURL to http://127.0.0.1:<port>, where port came strictly from the
// CLI's own authUrl redirect_uri. Non-loopback or mismatched-port URLs are
// rejected to prevent SSRF.
func replayLoopbackCallback(ctx context.Context, client *http.Client, expectedPort int, defaultPath, rawCallback string) error {
	u, err := url.Parse(rawCallback)
	if err != nil {
		return &BadRequestError{Message: "invalid callbackUrl"}
	}
	if u.Scheme != "http" {
		return &BadRequestError{Message: "callbackUrl must use http loopback redirect"}
	}
	if !isLoopbackHost(u.Hostname()) {
		return &BadRequestError{Message: "callbackUrl host must be loopback"}
	}
	if portStr := u.Port(); portStr != "" {
		port, err := strconv.Atoi(portStr)
		if err != nil || port != expectedPort {
			return &BadRequestError{Message: "callbackUrl port does not match pending login redirect_uri"}
		}
	} else {
		return &BadRequestError{Message: "callbackUrl must include loopback redirect port"}
	}

	targetPath := u.EscapedPath()
	if targetPath == "" {
		targetPath = defaultPath
	}
	if targetPath == "" {
		targetPath = "/"
	}
	if !strings.HasPrefix(targetPath, "/") {
		targetPath = "/" + targetPath
	}
	target := "http://127.0.0.1:" + strconv.Itoa(expectedPort) + targetPath
	if u.RawQuery != "" {
		target += "?" + u.RawQuery
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return &BadRequestError{Message: "invalid callback target"}
	}
	resp, err := client.Do(req)
	if err != nil {
		return &AuthError{Message: "failed to deliver OAuth callback to login listener", Err: err}
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode >= 400 {
		return &AuthError{Message: fmt.Sprintf("login listener rejected callback with HTTP %d", resp.StatusCode)}
	}
	return nil
}

func parseLoopbackRedirect(authURL string) (port int, path string) {
	u, err := url.Parse(authURL)
	if err != nil {
		return 0, ""
	}
	redirectRaw := u.Query().Get("redirect_uri")
	if redirectRaw == "" {
		return 0, ""
	}
	ru, err := url.Parse(redirectRaw)
	if err != nil || ru.Scheme != "http" || !isLoopbackHost(ru.Hostname()) {
		return 0, ""
	}
	p, err := strconv.Atoi(ru.Port())
	if err != nil || p <= 0 || p > 65535 {
		return 0, ""
	}
	return p, ru.EscapedPath()
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func extractOAuthCredential(harnessName, homeDir, strippedOutput string) (*harness.Credential, error) {
	switch harnessName {
	case harness.NameClaude:
		if tok := claudeOATRE.FindString(strippedOutput); tok != "" {
			return &harness.Credential{
				Harness: harness.NameClaude,
				Env:     map[string]string{"CLAUDE_CODE_OAUTH_TOKEN": tok},
			}, nil
		}
		files := map[string][]byte{}
		for _, rel := range []string{".claude/.credentials.json", ".claude.json"} {
			data, err := os.ReadFile(filepath.Join(homeDir, filepath.FromSlash(rel)))
			if err == nil && len(bytes.TrimSpace(data)) > 0 {
				files[rel] = data
			}
		}
		if len(files) > 0 {
			return &harness.Credential{
				Harness: harness.NameClaude,
				Files:   files,
			}, nil
		}
		return nil, &AuthError{Message: "claude login completed without producing a token or credential file"}
	case harness.NameAgy:
		bundle, err := harness.PackOAuthTarGz(homeDir)
		if err != nil {
			return nil, &AuthError{Message: "agy login completed without producing an OAuth bundle", Err: err}
		}
		return &harness.Credential{
			Harness:     harness.NameAgy,
			OAuthBundle: bundle,
		}, nil
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedHarness, harnessName)
	}
}

func extractFirstAuthURL(stripped string) string {
	match := authURLRE.FindString(stripped)
	if match == "" {
		return ""
	}
	return strings.TrimRight(match, `).,;'">]`)
}

type outputCapture struct {
	mu     sync.Mutex
	limit  int
	buf    bytes.Buffer
	notify chan struct{}
}

func newOutputCapture(limit int) *outputCapture {
	return &outputCapture{
		limit:  limit,
		notify: make(chan struct{}, 1),
	}
}

func (c *outputCapture) readFrom(r io.Reader) {
	tmp := make([]byte, 4096)
	for {
		n, err := r.Read(tmp)
		if n > 0 {
			c.mu.Lock()
			if rem := c.limit - c.buf.Len(); rem > 0 {
				chunk := tmp[:n]
				if len(chunk) > rem {
					chunk = chunk[:rem]
				}
				c.buf.Write(chunk)
			}
			c.mu.Unlock()
			select {
			case c.notify <- struct{}{}:
			default:
			}
		}
		if err != nil {
			return
		}
	}
}

func (c *outputCapture) text() string {
	c.mu.Lock()
	raw := c.buf.String()
	c.mu.Unlock()
	return ansiEscapeRE.ReplaceAllString(raw, "")
}

func (c *outputCapture) waitForAuthURL(ctx context.Context, waitDone <-chan error) (string, error) {
	for {
		if u := extractFirstAuthURL(c.text()); u != "" {
			return u, nil
		}
		select {
		case <-c.notify:
		case err := <-waitDone:
			if u := extractFirstAuthURL(c.text()); u != "" {
				return u, nil
			}
			if err != nil {
				return "", err
			}
			return "", io.EOF
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
}

func splitEnvCmd(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	return strings.Fields(raw)
}
