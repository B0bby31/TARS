package hands

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

const maxListedFiles = 500

// WorkspaceError indicates invalid tool inputs or a workspace confinement violation.
type WorkspaceError struct {
	Message string
}

func (e *WorkspaceError) Error() string {
	return e.Message
}

func workspaceErr(format string, args ...any) error {
	return &WorkspaceError{Message: fmt.Sprintf(format, args...)}
}

// CommandResult represents the outcome of run_command.
type CommandResult struct {
	ExitCode int    `json:"exit_code"`
	Stdout   string `json:"stdout"`
	Stderr   string `json:"stderr"`
	TimedOut bool   `json:"timed_out"`
}

// ResolveWorkspacePath resolves rawPath relative to workspaceRoot and rejects
// any traversal or symlink escape outside workspaceRoot.
func ResolveWorkspacePath(workspaceRoot, rawPath string) (string, error) {
	resolvedRoot, err := resolveWithAncestors(workspaceRoot)
	if err != nil {
		return "", workspaceErr("resolve workspace root %q: %v", workspaceRoot, err)
	}

	candidate := rawPath
	if strings.TrimSpace(candidate) == "" {
		candidate = "."
	}
	var joined string
	if filepath.IsAbs(candidate) {
		joined = filepath.Clean(candidate)
	} else {
		joined = filepath.Clean(filepath.Join(resolvedRoot, candidate))
	}

	resolvedTarget, err := resolveWithAncestors(joined)
	if err != nil {
		return "", workspaceErr("resolve path %q: %v", rawPath, err)
	}

	if !isWithinWorkspace(resolvedRoot, resolvedTarget) {
		return "", workspaceErr("path %q resolves outside workspace root %q", rawPath, resolvedRoot)
	}
	return resolvedTarget, nil
}

func resolveWithAncestors(path string) (string, error) {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}

	var missing []string
	cur := absPath
	for {
		if _, err := os.Lstat(cur); err == nil {
			resolved, err := filepath.EvalSymlinks(cur)
			if err != nil {
				return "", err
			}
			for i := len(missing) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, missing[i])
			}
			return filepath.Clean(resolved), nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}

		parent := filepath.Dir(cur)
		if parent == cur {
			return absPath, nil
		}
		missing = append(missing, filepath.Base(cur))
		cur = parent
	}
}

func isWithinWorkspace(root, target string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

// TruncateOutput clips text to at most maxBytes UTF-8 bytes without splitting multibyte runes.
func TruncateOutput(text string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(text) <= maxBytes {
		return text
	}

	const suffix = "\n...[truncated]"
	if maxBytes <= len(suffix) {
		return clipUTF8(suffix, maxBytes)
	}
	budget := maxBytes - len(suffix)
	return clipUTF8(text, budget) + suffix
}

func clipUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	clipped := s[:end]
	for len(clipped) > 0 && !utf8.ValidString(clipped) {
		_, size := utf8.DecodeLastRuneInString(clipped)
		if size <= 0 {
			break
		}
		clipped = clipped[:len(clipped)-size]
	}
	return clipped
}

// Tools implements the workspace-confined MCP tools exposed by tars-hands.
type Tools struct {
	cfg Config
	// Artifacts, when set, lets the publish_artifact tool keep files.
	Artifacts *Publisher
	// Terminal, when set, is shown what run_command runs and prints.
	Terminal *Terminal
}

// NewTools creates a Tools instance and ensures WorkspaceRoot exists.
func NewTools(cfg Config) (*Tools, error) {
	if err := os.MkdirAll(cfg.WorkspaceRoot, 0o755); err != nil {
		return nil, fmt.Errorf("create workspace root %s: %w", cfg.WorkspaceRoot, err)
	}
	return &Tools{cfg: cfg}, nil
}

func (t *Tools) defaultCwd() (string, error) {
	if info, err := os.Stat(t.cfg.RepoDir); err == nil && info.IsDir() {
		return resolveWithAncestors(t.cfg.RepoDir)
	}
	return resolveWithAncestors(t.cfg.WorkspaceRoot)
}

// RunCommand executes a bash command inside the workspace and returns captured output.
func (t *Tools) RunCommand(ctx context.Context, command, cwd string, timeoutSeconds *int) (CommandResult, error) {
	if t.cfg.ReadOnly {
		return CommandResult{}, errReadOnly("run_command")
	}
	if strings.TrimSpace(command) == "" {
		return CommandResult{}, workspaceErr("command must not be empty")
	}

	var workDir string
	var err error
	if strings.TrimSpace(cwd) != "" {
		workDir, err = ResolveWorkspacePath(t.cfg.WorkspaceRoot, cwd)
	} else {
		workDir, err = t.defaultCwd()
	}
	if err != nil {
		return CommandResult{}, err
	}

	info, err := os.Stat(workDir)
	if err != nil || !info.IsDir() {
		return CommandResult{}, workspaceErr("working directory does not exist: %s", workDir)
	}

	effectiveTimeout := t.cfg.CommandTimeoutSeconds
	if timeoutSeconds != nil {
		effectiveTimeout = *timeoutSeconds
		if effectiveTimeout < 1 {
			effectiveTimeout = 1
		} else if effectiveTimeout > t.cfg.CommandTimeoutSeconds {
			effectiveTimeout = t.cfg.CommandTimeoutSeconds
		}
	}

	cmdCtx, cancel := context.WithTimeout(ctx, time.Duration(effectiveTimeout)*time.Second)
	defer cancel()

	cmd := exec.Command("/bin/bash", "-c", command)
	cmd.Dir = workDir
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	var stdoutBuf, stderrBuf bytes.Buffer
	cmd.Stdout = &stdoutBuf
	cmd.Stderr = &stderrBuf
	if t.Terminal != nil {
		// Watchers see the command and its output as it comes. Both
		// streams go through one writer, so their lines do not tear.
		fmt.Fprintf(t.Terminal, "$ %s\n", command)
		cmd.Stdout = io.MultiWriter(&stdoutBuf, t.Terminal)
		cmd.Stderr = io.MultiWriter(&stderrBuf, t.Terminal)
	}

	if err := cmd.Start(); err != nil {
		return CommandResult{}, fmt.Errorf("start command: %w", err)
	}

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	var waitErr error
	timedOut := false
	select {
	case waitErr = <-waitCh:
	case <-cmdCtx.Done():
		timedOut = true
		if cmd.Process != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		waitErr = <-waitCh
	}

	stdoutStr := TruncateOutput(stdoutBuf.String(), t.cfg.MaxOutputBytes)
	stderrStr := stderrBuf.String()

	if timedOut {
		if strings.TrimSpace(stderrStr) == "" {
			stderrStr = fmt.Sprintf("Command timed out after %ds", effectiveTimeout)
		}
		return CommandResult{
			ExitCode: -1,
			Stdout:   stdoutStr,
			Stderr:   TruncateOutput(stderrStr, t.cfg.MaxOutputBytes),
			TimedOut: true,
		}, nil
	}

	exitCode := 0
	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			return CommandResult{}, fmt.Errorf("wait command: %w", waitErr)
		}
	}

	return CommandResult{
		ExitCode: exitCode,
		Stdout:   stdoutStr,
		Stderr:   TruncateOutput(stderrStr, t.cfg.MaxOutputBytes),
		TimedOut: false,
	}, nil
}

// ReadFile reads a UTF-8 file inside the workspace with optional 1-based line bounds.
func (t *Tools) ReadFile(path string, startLine, endLine *int) (string, error) {
	start := 1
	if startLine != nil {
		start = *startLine
	}
	if start < 1 {
		return "", workspaceErr("start_line must be >= 1")
	}
	if endLine != nil && *endLine < start {
		return "", workspaceErr("end_line must be >= start_line")
	}

	target, err := ResolveWorkspacePath(t.cfg.WorkspaceRoot, path)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(target)
	if err != nil || !info.Mode().IsRegular() {
		return "", workspaceErr("file not found: %s", path)
	}

	data, err := os.ReadFile(target)
	if err != nil {
		return "", fmt.Errorf("read file %s: %w", path, err)
	}

	text := strings.TrimSuffix(string(data), "\n")
	var lines []string
	if len(data) == 0 {
		lines = nil
	} else {
		lines = strings.Split(text, "\n")
	}

	upper := len(lines)
	if endLine != nil && *endLine < upper {
		upper = *endLine
	}

	var out []string
	for idx := start; idx <= upper; idx++ {
		out = append(out, fmt.Sprintf("%d: %s", idx, lines[idx-1]))
	}
	return TruncateOutput(strings.Join(out, "\n"), t.cfg.MaxOutputBytes), nil
}

// WriteFile creates or overwrites a file inside the workspace.
func (t *Tools) WriteFile(path, content string) (string, error) {
	if t.cfg.ReadOnly {
		return "", errReadOnly("write_file")
	}
	target, err := ResolveWorkspacePath(t.cfg.WorkspaceRoot, path)
	if err != nil {
		return "", err
	}
	if err := t.checkWritable("write_file", path, target); err != nil {
		return "", err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return "", fmt.Errorf("create parent directories for %s: %w", path, err)
	}
	if err := os.WriteFile(target, []byte(content), 0o644); err != nil {
		return "", fmt.Errorf("write file %s: %w", path, err)
	}

	resolvedRoot, err := resolveWithAncestors(t.cfg.WorkspaceRoot)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(resolvedRoot, target)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("Wrote %d bytes to %s", len(content), filepath.ToSlash(rel)), nil
}

// EditFile replaces all exact occurrences of target in a workspace file.
func (t *Tools) EditFile(path, targetText, replacement string) (string, error) {
	if t.cfg.ReadOnly {
		return "", errReadOnly("edit_file")
	}
	if targetText == "" {
		return "", workspaceErr("target must not be empty")
	}

	filePath, err := ResolveWorkspacePath(t.cfg.WorkspaceRoot, path)
	if err != nil {
		return "", err
	}
	if err := t.checkWritable("edit_file", path, filePath); err != nil {
		return "", err
	}
	info, err := os.Stat(filePath)
	if err != nil || !info.Mode().IsRegular() {
		return "", workspaceErr("file not found: %s", path)
	}

	raw, err := os.ReadFile(filePath)
	if err != nil {
		return "", fmt.Errorf("read file %s: %w", path, err)
	}

	original := string(raw)
	count := strings.Count(original, targetText)
	if count == 0 {
		return "", workspaceErr("target substring not found in %s", path)
	}

	updated := strings.ReplaceAll(original, targetText, replacement)
	if err := os.WriteFile(filePath, []byte(updated), info.Mode().Perm()); err != nil {
		return "", fmt.Errorf("write file %s: %w", path, err)
	}

	resolvedRoot, err := resolveWithAncestors(t.cfg.WorkspaceRoot)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(resolvedRoot, filePath)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("Replaced %d occurrence(s) in %s", count, filepath.ToSlash(rel)), nil
}

// ListFiles lists files under a workspace directory up to maxDepth, skipping .git.
func (t *Tools) ListFiles(path string, maxDepth *int) ([]string, error) {
	depthLimit := 4
	if maxDepth != nil {
		depthLimit = *maxDepth
	}
	if depthLimit < 1 {
		return nil, workspaceErr("max_depth must be >= 1")
	}

	base, err := ResolveWorkspacePath(t.cfg.WorkspaceRoot, path)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(base)
	if err != nil || !info.IsDir() {
		label := path
		if label == "" {
			label = "."
		}
		return nil, workspaceErr("directory not found: %s", label)
	}

	resolvedRoot, err := resolveWithAncestors(t.cfg.WorkspaceRoot)
	if err != nil {
		return nil, err
	}

	var results []string
	errStop := errors.New("limit reached")

	walkErr := filepath.WalkDir(base, func(cur string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		relToBase, err := filepath.Rel(base, cur)
		if err != nil {
			return err
		}

		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			depth := 0
			if relToBase != "." {
				depth = len(strings.Split(filepath.ToSlash(relToBase), "/"))
			}
			if depth >= depthLimit {
				return filepath.SkipDir
			}
			return nil
		}

		relToRoot, err := filepath.Rel(resolvedRoot, cur)
		if err != nil {
			return err
		}
		results = append(results, filepath.ToSlash(relToRoot))
		if len(results) >= maxListedFiles {
			return errStop
		}
		return nil
	})
	if walkErr != nil && !errors.Is(walkErr, errStop) {
		return nil, fmt.Errorf("walk directory: %w", walkErr)
	}

	sort.Strings(results)
	return results, nil
}

// SearchFiles searches workspace files for a regex pattern, skipping .git.
func (t *Tools) SearchFiles(ctx context.Context, pattern, path string) (string, error) {
	if pattern == "" {
		return "", workspaceErr("pattern must not be empty")
	}

	base, err := ResolveWorkspacePath(t.cfg.WorkspaceRoot, path)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(base); err != nil {
		label := path
		if label == "" {
			label = "."
		}
		return "", workspaceErr("search path not found: %s", label)
	}

	if rgBin, err := exec.LookPath("rg"); err == nil {
		rgCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		cmd := exec.CommandContext(rgCtx, rgBin, "--line-number", "--no-heading", "--glob", "!.git", pattern, base)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		runErr := cmd.Run()
		if runErr == nil {
			return TruncateOutput(strings.TrimSpace(stdout.String()), t.cfg.MaxOutputBytes), nil
		}
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) && exitErr.ExitCode() == 1 {
			return "", nil
		}
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = runErr.Error()
		}
		return "", workspaceErr("rg failed: %s", msg)
	}

	compiled, err := regexp.Compile(pattern)
	if err != nil {
		return "", workspaceErr("invalid regex pattern: %v", err)
	}

	resolvedRoot, err := resolveWithAncestors(t.cfg.WorkspaceRoot)
	if err != nil {
		return "", err
	}

	var matches []string
	walkErr := filepath.WalkDir(base, func(cur string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		raw, err := os.ReadFile(cur)
		if err != nil || !utf8.Valid(raw) {
			return nil
		}
		rel, err := filepath.Rel(resolvedRoot, cur)
		if err != nil {
			return err
		}
		slashRel := filepath.ToSlash(rel)
		lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
		for idx, line := range lines {
			if compiled.MatchString(line) {
				matches = append(matches, fmt.Sprintf("%s:%d:%s", slashRel, idx+1, line))
			}
		}
		return nil
	})
	if walkErr != nil {
		return "", fmt.Errorf("search workspace: %w", walkErr)
	}

	return TruncateOutput(strings.Join(matches, "\n"), t.cfg.MaxOutputBytes), nil
}
