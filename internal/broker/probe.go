package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/harness"
	"github.com/b0bby31/tars/pkg/api"
)

const (
	defaultProbeTimeout = 30 * time.Second
	maxProbeStderrBytes = 16 << 10
)

// ProbeConfig configures ephemeral ACP model probing.
type ProbeConfig struct {
	BaseSettingsFile string
	ClaudeBin        string
	AgyBin           string
	Timeout          time.Duration
	BaseEnv          []string
}

// BuildDirectCredential constructs a harness.Credential from direct API key or
// token input without logging or mutating the caller's values.
func BuildDirectCredential(harnessName, apiKey, token string) (*harness.Credential, error) {
	if !harness.Supported(harnessName) {
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedHarness, harnessName)
	}
	apiKey = strings.TrimSpace(apiKey)
	token = strings.TrimSpace(token)
	switch harnessName {
	case harness.NameClaude:
		if token != "" {
			return &harness.Credential{
				Harness: harnessName,
				Env:     map[string]string{"CLAUDE_CODE_OAUTH_TOKEN": token},
			}, nil
		}
		if apiKey != "" {
			return &harness.Credential{
				Harness: harnessName,
				Env:     map[string]string{"ANTHROPIC_API_KEY": apiKey},
			}, nil
		}
		return nil, &BadRequestError{Message: "claude requires apiKey or token"}
	case harness.NameAgy:
		val := apiKey
		if val == "" {
			val = token
		}
		if val == "" {
			return nil, &BadRequestError{Message: "agy requires apiKey or token"}
		}
		return &harness.Credential{
			Harness: harnessName,
			Env:     map[string]string{"GEMINI_API_KEY": val},
		}, nil
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedHarness, harnessName)
	}
}

// ExtractModels reads advertised models and default model ID from an ACP
// session/new response, inspecting both models and configOptions.
func ExtractModels(resp acp.NewSessionResponse) ([]api.HarnessModel, string) {
	var (
		models       []api.HarnessModel
		seen         = map[string]int{}
		defaultModel string
	)
	add := func(id, name, desc string) {
		id = strings.TrimSpace(id)
		if id == "" {
			return
		}
		name = strings.TrimSpace(name)
		if name == "" {
			name = id
		}
		desc = strings.TrimSpace(desc)
		if idx, exists := seen[id]; exists {
			if models[idx].Description == "" && desc != "" {
				models[idx].Description = desc
			}
			if models[idx].Name == id && name != id {
				models[idx].Name = name
			}
			return
		}
		seen[id] = len(models)
		models = append(models, api.HarnessModel{
			ModelID:     id,
			Name:        name,
			Description: desc,
		})
	}

	if resp.Models != nil {
		if id := strings.TrimSpace(resp.Models.CurrentModelID); id != "" {
			defaultModel = id
		}
		for _, m := range resp.Models.AvailableModels {
			add(m.ModelID, m.Name, m.Description)
		}
	}
	for _, opt := range resp.ConfigOptions {
		if opt.Category != "model" && opt.ID != "model" {
			continue
		}
		if defaultModel == "" && len(opt.CurrentValue) > 0 {
			var cur string
			if err := json.Unmarshal(opt.CurrentValue, &cur); err == nil {
				defaultModel = strings.TrimSpace(cur)
			}
		}
		for _, sel := range acp.ParseConfigSelectOptions(opt.Options) {
			add(sel.Value, sel.Name, sel.Description)
		}
	}

	if models == nil {
		models = []api.HarnessModel{}
	}
	if defaultModel == "" && len(models) > 0 {
		defaultModel = models[0].ModelID
	}
	return models, defaultModel
}

// ProbeModels launches the given harness in an isolated 0700 temp directory,
// executes ACP initialize + session/new, extracts available models, and tears
// down the subprocess group and temp directory before returning.
func ProbeModels(ctx context.Context, harnessName string, cred *harness.Credential, cfg ProbeConfig) ([]api.HarnessModel, string, error) {
	if !harness.Supported(harnessName) {
		return nil, "", fmt.Errorf("%w: %q", ErrUnsupportedHarness, harnessName)
	}
	if cred == nil {
		return nil, "", &BadRequestError{Message: "credential is required"}
	}
	if cred.Harness != "" && cred.Harness != harnessName {
		return nil, "", &BadRequestError{Message: fmt.Sprintf("credential harness %q does not match %q", cred.Harness, harnessName)}
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultProbeTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	tmpDir, err := os.MkdirTemp("", "tars-probe-*")
	if err != nil {
		return nil, "", fmt.Errorf("create temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	if err := os.Chmod(tmpDir, 0o700); err != nil {
		return nil, "", fmt.Errorf("chmod temp dir: %w", err)
	}
	homeDir := filepath.Join(tmpDir, "home")
	workDir := filepath.Join(tmpDir, "work")
	for _, dir := range []string{homeDir, workDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, "", fmt.Errorf("create %s: %w", dir, err)
		}
	}

	baseEnv := cfg.BaseEnv
	if baseEnv == nil {
		baseEnv = os.Environ()
	}
	// Set HOME before Stage so SanitizeEnv does not strip provider keys added
	// by Stage itself.
	stageEnv := harness.SanitizeEnv(baseEnv, map[string]string{"HOME": homeDir})
	launch, err := harness.Stage(harnessName, cred, &harness.SessionBundle{}, harness.StageConfig{
		HomeDir:          homeDir,
		BaseSettingsFile: cfg.BaseSettingsFile,
		ClaudeBin:        cfg.ClaudeBin,
		AgyBin:           cfg.AgyBin,
		BaseEnv:          stageEnv,
	})
	if err != nil {
		return nil, "", fmt.Errorf("stage %s: %w", harnessName, err)
	}

	cmd := exec.Command(launch.Command[0], launch.Command[1:]...)
	cmd.Dir = workDir
	cmd.Env = launch.Env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, "", fmt.Errorf("open stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, "", fmt.Errorf("open stdout pipe: %w", err)
	}
	stderr := newLimitedBuffer(maxProbeStderrBytes)
	cmd.Stderr = stderr

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, "", fmt.Errorf("start %s: %w", harnessName, err)
	}

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- cmd.Wait()
	}()

	handler := &probeHandler{}
	conn := acp.NewConn(acp.NewLineTransport(stdout, stdin, multiCloser{stdin, stdout}), handler)
	conn.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	handler.mu.Lock()
	handler.conn = conn
	handler.mu.Unlock()
	runDone := make(chan error, 1)
	go func() {
		runDone <- conn.Run()
	}()

	defer func() {
		_ = conn.Close()
		killProcessGroup(cmd)
		select {
		case <-waitDone:
		case <-time.After(3 * time.Second):
		}
		select {
		case <-runDone:
		case <-time.After(1 * time.Second):
		}
	}()

	var initResp acp.InitializeResponse
	initReq := acp.InitializeRequest{
		ProtocolVersion: acp.ProtocolVersion,
		ClientInfo: &acp.Implementation{
			Name:    "tars-harness-broker",
			Version: "1",
		},
	}
	if err := conn.Call(ctx, acp.MethodInitialize, initReq, &initResp); err != nil {
		return nil, "", wrapProbeError(harnessName, "initialize", err, stderr.String(), cred)
	}

	var newResp acp.NewSessionResponse
	newReq := acp.SessionRequest{
		Cwd:        workDir,
		MCPServers: []acp.MCPServer{},
	}
	if err := conn.Call(ctx, acp.MethodSessionNew, newReq, &newResp); err != nil {
		return nil, "", wrapProbeError(harnessName, "session/new", err, stderr.String(), cred)
	}

	models, defaultModel := ExtractModels(newResp)
	return models, defaultModel, nil
}

func wrapProbeError(harnessName, step string, err error, stderr string, cred *harness.Credential) error {
	var rpcErr *acp.Error
	if errors.As(err, &rpcErr) {
		msg := redactSecrets(rpcErr.Message, cred)
		return &AuthError{
			Message: fmt.Sprintf("%s %s failed: %s", harnessName, step, msg),
			Err:     err,
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &AuthError{
			Message: fmt.Sprintf("%s %s timed out", harnessName, step),
			Err:     err,
		}
	}
	if errors.Is(err, acp.ErrClosed) || errors.Is(err, io.EOF) {
		detail := strings.TrimSpace(redactSecrets(stderr, cred))
		if len(detail) > 256 {
			detail = detail[:256]
		}
		if detail != "" {
			return &AuthError{
				Message: fmt.Sprintf("%s exited during %s: %s", harnessName, step, detail),
				Err:     err,
			}
		}
		return &AuthError{
			Message: fmt.Sprintf("%s closed connection during %s", harnessName, step),
			Err:     err,
		}
	}
	return fmt.Errorf("%s %s: %w", harnessName, step, err)
}

func redactSecrets(text string, cred *harness.Credential) string {
	if cred == nil || text == "" {
		return text
	}
	for _, v := range cred.Env {
		if len(v) >= 4 {
			text = strings.ReplaceAll(text, v, "[redacted]")
		}
	}
	return text
}

type probeHandler struct {
	mu   sync.Mutex
	conn *acp.Conn
}

func (h *probeHandler) Notification(string, json.RawMessage) {}

func (h *probeHandler) Request(id json.RawMessage, method string, _ json.RawMessage) {
	h.mu.Lock()
	c := h.conn
	h.mu.Unlock()
	if c == nil {
		return
	}
	if method == acp.MethodRequestPermission {
		_ = c.Respond(id, acp.PermissionResponse{Outcome: acp.PermissionOutcome{Outcome: "cancelled"}})
		return
	}
	_ = c.RespondError(id, acp.CodeMethodNotFound, "method not supported during model probe")
}

type multiCloser []io.Closer

func (m multiCloser) Close() error {
	var first error
	for _, c := range m {
		if c == nil {
			continue
		}
		if err := c.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

type limitedBuffer struct {
	mu    sync.Mutex
	limit int
	buf   bytes.Buffer
}

func newLimitedBuffer(limit int) *limitedBuffer {
	return &limitedBuffer{limit: limit}
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if rem := b.limit - b.buf.Len(); rem > 0 {
		if len(p) > rem {
			b.buf.Write(p[:rem])
		} else {
			b.buf.Write(p)
		}
	}
	return len(p), nil
}

func (b *limitedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func killProcessGroup(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	pid := cmd.Process.Pid
	if pid > 0 {
		_ = syscall.Kill(-pid, syscall.SIGKILL)
	}
	_ = cmd.Process.Kill()
}
