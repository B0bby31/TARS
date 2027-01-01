// Package inprocess is a runtime whose agents are fake harnesses running as
// goroutines, driven over ACP like any other harness. It lets the API run
// with no sandbox, no relay and no child process.
package inprocess

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/b0bby31/tars/internal/acp"
	"github.com/b0bby31/tars/internal/acplink"
	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/fakeharness"
	"github.com/b0bby31/tars/internal/store"
)

// workspace is the directory the fake harness is told it works in. Nothing
// is read from it.
const workspace = "/workspace"

// Runtime starts one fake harness per session.
type Runtime struct {
	// Servers, when set, returns the MCP servers of a session.
	Servers func(ctx context.Context, sessionID string) ([]acp.MCPServer, error)
	// Attach receives each agent's link; it is engine.Engine.Attach.
	Attach func(ctx context.Context, sessionID string, link engine.Link) error
	// StartDelay postpones each attach, for tests of the starting state.
	StartDelay time.Duration
	// FailStart makes provisioning fail for these session ids.
	FailStart func(sessionID string) error
	// Rehydrate, when set, returns what a waking session's harness is set
	// up from; it is engine.Engine.Rehydrate.
	Rehydrate func(ctx context.Context, sessionID string) (*engine.Rehydration, error)
	// Memory is where the harnesses keep their sessions, so that one
	// started after a suspension can load what the last one had.
	Memory fakeharness.Memory

	mu     sync.Mutex
	agents map[string]context.CancelFunc
}

// pipes closes both directions of a harness's standard streams.
type pipes []io.Closer

func (p pipes) Close() error {
	for _, c := range p {
		_ = c.Close()
	}
	return nil
}

// Provision implements engine.Runtime.
func (r *Runtime) Provision(ctx context.Context, s *store.Session) error {
	if r.FailStart != nil {
		if err := r.FailStart(s.ID); err != nil {
			return err
		}
	}
	if r.StartDelay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.StartDelay):
		}
	}
	toHarness, clientOut := io.Pipe()
	clientIn, fromHarness := io.Pipe()
	all := pipes{toHarness, clientOut, clientIn, fromHarness}
	run, stop := context.WithCancel(context.Background())
	stopAll := func() {
		stop()
		_ = all.Close()
	}
	go func() {
		// A scripted crash ends the harness the way a dead process would.
		_ = fakeharness.Run(run, fakeharness.Options{
			In: toHarness, Out: fromHarness, ExpectCwd: workspace, Memory: &r.Memory, Exit: func(int) { stopAll() },
		})
		stopAll()
	}()
	setup := acplink.Setup{Cwd: workspace, Model: s.Model}
	if r.Servers != nil {
		servers, err := r.Servers(ctx, s.ID)
		if err != nil {
			stopAll()
			return err
		}
		setup.MCPServers = servers
	}
	if r.Rehydrate != nil {
		before, err := r.Rehydrate(ctx, s.ID)
		if err != nil {
			stopAll()
			return err
		}
		if before != nil {
			setup.Rehydrate, setup.Seed = before.Link, acplink.Seed(before.Messages)
		}
	}
	link, err := acplink.Open(ctx, acp.NewLineTransport(clientIn, clientOut, all), setup)
	if err != nil {
		stopAll()
		return err
	}
	r.mu.Lock()
	if r.agents == nil {
		r.agents = map[string]context.CancelFunc{}
	}
	old := r.agents[s.ID]
	r.agents[s.ID] = stopAll
	r.mu.Unlock()
	if old != nil {
		old()
	}
	return r.Attach(ctx, s.ID, link)
}

// Suspend implements engine.Suspender: the harness goes, what it stored of
// its sessions stays.
func (r *Runtime) Suspend(ctx context.Context, sessionID string) error {
	return r.Release(ctx, sessionID)
}

// Release implements engine.Runtime.
func (r *Runtime) Release(_ context.Context, sessionID string) error {
	r.mu.Lock()
	stop := r.agents[sessionID]
	delete(r.agents, sessionID)
	r.mu.Unlock()
	if stop != nil {
		stop()
	}
	return nil
}
