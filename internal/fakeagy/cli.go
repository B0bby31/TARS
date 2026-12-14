package fakeagy

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/b0bby31/tars/pkg/contract"
)

// Exit codes returned by Main besides a script's own ExitCode.
const (
	ExitStepFailed  = 1   // a step failed or the environment is invalid
	ExitUsage       = 2   // argv does not match what tars-brain-runner passes
	ExitTimeout     = 124 // --print-timeout elapsed
	ExitInterrupted = 143 // SIGTERM/SIGINT (128+15)
)

var errPrintTimeout = errors.New("print timeout exceeded")

// Flags holds the agy flags tars-brain-runner passes (see buildAgyArgs).
type Flags struct {
	Prompt               string
	Settings             string
	DisableSlashCommands bool
	Model                string
	Effort               string
	OutputFormat         string
	PrintTimeout         time.Duration
	LogFile              string
}

// ParseArgs parses agy argv (without argv[0]). Unknown flags and positional
// arguments are rejected so drift in tars-brain-runner's argv fails loudly.
func ParseArgs(args []string) (Flags, error) {
	var f Flags
	fs := flag.NewFlagSet("agy", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&f.Prompt, "p", "", "prompt")
	fs.StringVar(&f.Settings, "settings", "", "settings file")
	fs.BoolVar(&f.DisableSlashCommands, "disable-slash-commands", false, "disable slash commands")
	fs.StringVar(&f.Model, "model", "", "model")
	fs.StringVar(&f.Effort, "effort", "", "effort")
	fs.StringVar(&f.OutputFormat, "output-format", "", "output format")
	fs.DurationVar(&f.PrintTimeout, "print-timeout", 0, "print timeout")
	fs.StringVar(&f.LogFile, "log-file", "", "log file")

	if err := fs.Parse(args); err != nil {
		return Flags{}, err
	}
	if fs.NArg() > 0 {
		return Flags{}, fmt.Errorf("unexpected positional arguments: %q", fs.Args())
	}
	if strings.TrimSpace(f.Prompt) == "" {
		return Flags{}, errors.New("-p must be set and non-empty")
	}
	return f, nil
}

// Main runs the fake agy CLI and returns the process exit code. ctx should be
// cancelled on SIGTERM/SIGINT.
func Main(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	fail := func(code int, format string, a ...any) int {
		fmt.Fprintf(stderr, "fake-agy: "+format+"\n", a...)
		return code
	}

	flags, err := ParseArgs(args)
	if err != nil {
		return fail(ExitUsage, "%v", err)
	}

	if flags.Settings != "" {
		if err := checkJSONFile(flags.Settings); err != nil {
			return fail(ExitStepFailed, "settings: %v", err)
		}
	}

	home := getenv("HOME")
	if home == "" {
		return fail(ExitStepFailed, "HOME is not set")
	}
	mcpCfg, err := loadSeededHome(home)
	if err != nil {
		return fail(ExitStepFailed, "seeded home: %v", err)
	}

	script, err := ExtractScript(flags.Prompt)
	if errors.Is(err, ErrNoScript) {
		// Manual poking: prove connectivity to the sandbox and report its tools.
		script = Script{Steps: []Step{{Op: OpListTools, Print: true}}}
	} else if err != nil {
		return fail(ExitStepFailed, "%v", err)
	}

	runCtx := ctx
	if flags.PrintTimeout > 0 {
		var cancel context.CancelFunc
		runCtx, cancel = context.WithTimeoutCause(ctx, flags.PrintTimeout, errPrintTimeout)
		defer cancel()
	}

	r := newRunner(mcpCfg, stdout)
	defer r.close()

	if err := r.run(runCtx, script); err != nil {
		switch {
		case ctx.Err() != nil:
			return fail(ExitInterrupted, "interrupted: %v", err)
		case errors.Is(context.Cause(runCtx), errPrintTimeout):
			return fail(ExitTimeout, "%v after %s: %v", errPrintTimeout, flags.PrintTimeout, err)
		default:
			return fail(ExitStepFailed, "%v", err)
		}
	}
	return script.ExitCode
}

// loadSeededHome checks the files tars-brain-runner seed-home copies into
// $HOME and returns the parsed MCP config.
func loadSeededHome(home string) (contract.MCPConfig, error) {
	geminiDir := filepath.Join(home, ".gemini")
	if _, err := os.Stat(filepath.Join(geminiDir, "GEMINI.md")); err != nil {
		return contract.MCPConfig{}, fmt.Errorf("policy: %w", err)
	}

	raw, err := os.ReadFile(filepath.Join(geminiDir, "config", contract.MCPConfigFile))
	if err != nil {
		return contract.MCPConfig{}, err
	}
	var cfg contract.MCPConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return contract.MCPConfig{}, fmt.Errorf("parse %s: %w", contract.MCPConfigFile, err)
	}
	if err := cfg.Validate(); err != nil {
		return contract.MCPConfig{}, fmt.Errorf("validate %s: %w", contract.MCPConfigFile, err)
	}
	return cfg, nil
}

func checkJSONFile(path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !json.Valid(raw) {
		return fmt.Errorf("%s is not valid JSON", path)
	}
	return nil
}
