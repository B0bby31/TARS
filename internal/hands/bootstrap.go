package hands

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// CommandRunner executes a subprocess command during workspace bootstrap.
type CommandRunner func(ctx context.Context, name string, args ...string) error

// DefaultCommandRunner executes the command using os/exec and captures stderr on failure.
func DefaultCommandRunner(ctx context.Context, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, msg)
		}
		return fmt.Errorf("%s %s: %w", name, strings.Join(args, " "), err)
	}
	return nil
}

// BootstrapWorkspace configures global git identity/auth and clones RepoURL when configured.
func BootstrapWorkspace(ctx context.Context, cfg Config, getenv func(string) string, runner CommandRunner) error {
	if getenv == nil {
		getenv = os.Getenv
	}
	if runner == nil {
		runner = DefaultCommandRunner
	}

	if err := os.MkdirAll(cfg.WorkspaceRoot, 0o755); err != nil {
		return fmt.Errorf("create workspace root %s: %w", cfg.WorkspaceRoot, err)
	}

	gitConfigs := [][]string{
		{"config", "--global", "user.name", cfg.GitAuthorName},
		{"config", "--global", "user.email", cfg.GitAuthorEmail},
		{"config", "--global", "--add", "safe.directory", "*"},
	}
	for _, args := range gitConfigs {
		if err := runner(ctx, "git", args...); err != nil {
			return fmt.Errorf("configure git: %w", err)
		}
	}

	if getenv("GH_TOKEN") != "" || getenv("GITHUB_TOKEN") != "" {
		slog.Info("configuring git credential helper via gh auth setup-git")
		if err := runner(ctx, "gh", "auth", "setup-git"); err != nil {
			return fmt.Errorf("setup gh git auth: %w", err)
		}
	}

	if cfg.RepoURL == "" {
		return nil
	}

	gitDir := filepath.Join(cfg.RepoDir, ".git")
	if _, err := os.Stat(gitDir); err == nil {
		slog.Info("repository already cloned", "repo_dir", cfg.RepoDir)
		return nil
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat %s: %w", gitDir, err)
	}

	if err := os.MkdirAll(filepath.Dir(cfg.RepoDir), 0o755); err != nil {
		return fmt.Errorf("create parent dir for %s: %w", cfg.RepoDir, err)
	}

	cloneArgs := []string{"clone"}
	if cfg.RepoBranch != "" {
		cloneArgs = append(cloneArgs, "--branch", cfg.RepoBranch)
	}
	cloneArgs = append(cloneArgs, cfg.RepoURL, cfg.RepoDir)

	slog.Info("cloning repository", "repo_url", cfg.RepoURL, "repo_dir", cfg.RepoDir)
	if err := runner(ctx, "git", cloneArgs...); err != nil {
		return fmt.Errorf("clone repository: %w", err)
	}
	return nil
}
