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
	JSONSchema           string
	PrintTimeout         time.Duration
	LogFile              string
}

// requiredFlags are always passed by tars-brain-runner; dropping one would
// weaken the Brain's lockdown, so their absence is drift too.
var requiredFlags = []string{"p", "settings", "disable-slash-commands"}

// ParseArgs parses agy argv (without argv[0]). Unknown flags, positional
// arguments and missing required flags are rejected so drift in
// tars-brain-runner's argv fails loudly in either direction.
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
	fs.StringVar(&f.JSONSchema, "json-schema", "", "json schema file")
	fs.DurationVar(&f.PrintTimeout, "print-timeout", 0, "print timeout")
	fs.StringVar(&f.LogFile, "log-file", "", "log file")

	if err := fs.Parse(args); err != nil {
		return Flags{}, err
	}
	if fs.NArg() > 0 {
		return Flags{}, fmt.Errorf("unexpected positional arguments: %q", fs.Args())
	}
	set := map[string]bool{}
	fs.Visit(func(fl *flag.Flag) { set[fl.Name] = true })
	for _, name := range requiredFlags {
		if !set[name] {
			return Flags{}, fmt.Errorf("required flag -%s not passed", name)
		}
	}
	if strings.TrimSpace(f.Prompt) == "" {
		return Flags{}, errors.New("-p must be non-empty")
	}
	if strings.TrimSpace(f.Settings) == "" {
		return Flags{}, errors.New("--settings must be non-empty")
	}
	if !f.DisableSlashCommands {
		return Flags{}, errors.New("--disable-slash-commands must be true")
	}
	if set["json-schema"] && strings.TrimSpace(f.JSONSchema) == "" {
		return Flags{}, errors.New("--json-schema must be non-empty when set")
	}
	if f.PrintTimeout < 0 {
		return Flags{}, fmt.Errorf("--print-timeout %s must not be negative", f.PrintTimeout)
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

	if err := checkJSONFile(flags.Settings); err != nil {
		return fail(ExitStepFailed, "settings: %v", err)
	}
	if flags.JSONSchema != "" {
		if err := checkJSONFile(flags.JSONSchema); err != nil {
			return fail(ExitStepFailed, "json-schema: %v", err)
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

// loadSeededHome checks everything tars-brain-runner seed-home writes into
// $HOME and returns the parsed MCP config.
func loadSeededHome(home string) (contract.MCPConfig, error) {
	geminiDir := filepath.Join(home, ".gemini")
	agyCliDir := filepath.Join(geminiDir, "antigravity-cli")

	if err := checkNonEmptyFile(filepath.Join(geminiDir, "GEMINI.md")); err != nil {
		return contract.MCPConfig{}, fmt.Errorf("policy: %w", err)
	}
	if err := checkJSONFile(filepath.Join(agyCliDir, "settings.json")); err != nil {
		return contract.MCPConfig{}, fmt.Errorf("settings: %w", err)
	}
	// seed-home makes the MCP schema cache read-only so agy loads tools eagerly.
	mcpCache := filepath.Join(agyCliDir, "mcp")
	info, err := os.Stat(mcpCache)
	if err != nil {
		return contract.MCPConfig{}, fmt.Errorf("mcp cache dir: %w", err)
	}
	if !info.IsDir() || info.Mode().Perm() != 0o500 {
		return contract.MCPConfig{}, fmt.Errorf("mcp cache dir %s: want directory with mode 0500, got %s", mcpCache, info.Mode())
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

func checkNonEmptyFile(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", path)
	}
	if info.Size() == 0 {
		return fmt.Errorf("%s is empty", path)
	}
	return nil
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
