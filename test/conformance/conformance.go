// Package conformance is a black-box test suite for the v1 API in docs/api.
//
// It takes a base URL and a token and knows nothing about the backend behind
// them. Every response is validated against openapi.yaml and every SSE frame
// against the AG-UI schema; the checks then cover what a schema cannot say.
//
// The suite reads GET /v1/capabilities first. A feature whose flag is false is
// checked to answer 501 CAPABILITY_UNSUPPORTED; turning a flag on activates
// that feature's checks.
package conformance

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/b0bby31/tars/internal/apischema"
	"github.com/b0bby31/tars/pkg/api"
)

// Config says where the backend is and how the suite may drive its agent.
type Config struct {
	// BaseURL is the server root, without /v1.
	BaseURL string
	Token   string
	// Scripted means the default profile's agent is the fake harness, so checks
	// can dictate its behaviour through prompts. Without it, checks that need
	// a particular agent behaviour are skipped.
	Scripted bool
	// SpecDir is docs/api. Empty means it is found from the working directory.
	SpecDir string
	// HTTPClient defaults to a client without a timeout; checks bound their
	// own waits.
	HTTPClient *http.Client
	// Patience bounds each wait for the backend to make progress.
	Patience time.Duration
}

// Env is what a check works with.
type Env struct {
	Config
	Contract *apischema.Contract
	Caps     api.CapabilitiesResponse
}

// Check is one conformance check.
type Check struct {
	// Name is a slash-separated path, such as "discovery/capabilities".
	Name string
	// Needs reports why the check cannot run against this backend, or "".
	Needs func(e *Env) string
	Run   func(ctx context.Context, e *Env) error
}

// ErrSkip is returned, wrapped, by a check that does not apply.
var ErrSkip = errors.New("skipped")

func skipf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrSkip, fmt.Sprintf(format, args...))
}

var registry []Check

func register(checks ...Check) { registry = append(registry, checks...) }

// Checks returns every check, sorted by name.
func Checks() []Check {
	out := append([]Check(nil), registry...)
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// NewEnv loads the contract and reads the backend's capabilities.
func NewEnv(ctx context.Context, cfg Config) (*Env, error) {
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{}
	}
	if cfg.Patience == 0 {
		cfg.Patience = 30 * time.Second
	}
	contract, err := apischema.Load(cfg.SpecDir)
	if err != nil {
		return nil, fmt.Errorf("load contract: %w", err)
	}
	e := &Env{Config: cfg, Contract: contract}
	// A capabilities response that violates the contract is reported by its
	// own check; here it only has to be readable.
	res, err := e.Get(ctx, "/v1/capabilities")
	if res == nil {
		return nil, fmt.Errorf("read capabilities: %w", err)
	}
	if res.Status != http.StatusOK {
		return nil, fmt.Errorf("read capabilities: status %d: %s", res.Status, truncate(res.Body))
	}
	if err := res.Decode(&e.Caps); err != nil {
		return nil, fmt.Errorf("read capabilities: %w", err)
	}
	return e, nil
}

// Result is the outcome of one check.
type Result struct {
	Name    string
	Skipped string
	Err     error
}

// RunAll runs every check whose name has the given prefix.
func RunAll(ctx context.Context, e *Env, prefix string) []Result {
	var out []Result
	for _, c := range Checks() {
		if !strings.HasPrefix(c.Name, prefix) {
			continue
		}
		out = append(out, RunCheck(ctx, e, c))
	}
	return out
}

// RunCheck runs one check.
func RunCheck(ctx context.Context, e *Env, c Check) Result {
	r := Result{Name: c.Name}
	if c.Needs != nil {
		if why := c.Needs(e); why != "" {
			r.Skipped = why
			return r
		}
	}
	err := c.Run(ctx, e)
	if errors.Is(err, ErrSkip) {
		r.Skipped = err.Error()
		return r
	}
	r.Err = err
	return r
}

// problems collects independent findings within one check.
type problems []string

func (p *problems) addf(format string, args ...any) {
	*p = append(*p, fmt.Sprintf(format, args...))
}

func (p *problems) add(err error) {
	if err != nil {
		*p = append(*p, err.Error())
	}
}

func (p problems) err() error {
	if len(p) == 0 {
		return nil
	}
	return errors.New(strings.Join(p, "\n"))
}

// Capability requirements, for Check.Needs.

func needsScripted(e *Env) string {
	if !e.Scripted {
		return "needs a scripted agent"
	}
	return ""
}

func all(needs ...func(*Env) string) func(*Env) string {
	return func(e *Env) string {
		for _, n := range needs {
			if why := n(e); why != "" {
				return why
			}
		}
		return ""
	}
}

func needsFlag(name string, on func(*Env) bool) func(*Env) string {
	return func(e *Env) string {
		if !on(e) {
			return "capability " + name + " is off"
		}
		return ""
	}
}

var (
	needsSessions     = needsFlag("sessions", func(e *Env) bool { return e.Caps.Capabilities.Sessions })
	needsWorkspaces   = needsFlag("workspaces", func(e *Env) bool { return e.Caps.Capabilities.Workspaces })
	needsInterrupts   = needsFlag("interrupts", func(e *Env) bool { return e.Caps.Capabilities.Interrupts })
	needsSessionTrees = needsFlag("sessionTrees", func(e *Env) bool { return e.Caps.Capabilities.SessionTrees })
	needsArtifacts    = needsFlag("artifacts", func(e *Env) bool { return e.Caps.Capabilities.Artifacts })
	needsHibernation  = needsFlag("hibernation", func(e *Env) bool { return e.Caps.Capabilities.Hibernation })
	needsLiveViews    = needsFlag("liveViews", func(e *Env) bool { return len(e.Caps.Capabilities.LiveViews) > 0 })
)

var _ = []any{needsScripted, all, needsSessions, needsWorkspaces, needsInterrupts, needsSessionTrees, needsArtifacts, needsHibernation, needsLiveViews}
