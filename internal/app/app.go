// Package app wires the session API together: store, engine, runtime and
// HTTP handler.
package app

import (
	"log/slog"
	"net/http"

	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/httpapi"
	"github.com/b0bby31/tars/internal/runtime/inprocess"
	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/internal/store/memory"
	"github.com/b0bby31/tars/internal/stream"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
)

// Version is the build version, set at link time.
var Version = "dev"

// Config describes one replica.
type Config struct {
	// Token is the API's bearer token.
	Token string
	// Store is the durable state; nil means in memory.
	Store store.Store
	// Profiles are the agent profiles; nil means DevProfiles.
	Profiles engine.Profiles
	Engine   engine.Config
	Stream   stream.Options
	Logger   *slog.Logger
}

// App is a running replica.
type App struct {
	Engine  *engine.Engine
	Handler http.Handler
	// Runtime is the in-process runtime, for tests that steer it.
	Runtime *inprocess.Runtime
	store   store.Store
}

// DevProfiles are the profiles of a deployment without a cluster: a default
// profile, and one that cannot run.
func DevProfiles() engine.StaticProfiles {
	limits := api.ProfileLimits{
		DefaultRunTimeoutSeconds: 900, MaxRunTimeoutSeconds: 3600,
		DefaultIdleTTLSeconds: 300, MaxIdleTTLSeconds: 1800, MaxLifetimeSeconds: 14400,
	}
	caps := func(name string) agui.AgentCapabilities {
		return agui.AgentCapabilities{
			Identity:  &agui.IdentityCapabilities{Name: name, Type: "scripted-agent"},
			Transport: &agui.TransportCapabilities{Streaming: agui.Ptr(true)},
		}
	}
	return engine.StaticProfiles{
		{
			Name: engine.DefaultProfile, Description: "A scripted agent that runs inside the orchestrator.",
			Runnable: true, Capabilities: caps(engine.DefaultProfile), Limits: limits,
			Orchestration: api.ProfileOrchestration{AllowedChildProfiles: []string{}},
		},
		{
			Name: "unavailable", Description: "A profile that cannot run, for exercising clients.",
			Runnable: false, Problems: []string{"no sandbox template is configured"},
			Capabilities: caps("unavailable"), Limits: limits,
			Orchestration: api.ProfileOrchestration{AllowedChildProfiles: []string{}},
		},
	}
}

// New builds a replica whose agents run in process.
func New(cfg Config) *App {
	st := cfg.Store
	if st == nil {
		st = memory.New()
	}
	profiles := cfg.Profiles
	if profiles == nil {
		profiles = DevProfiles()
	}
	if cfg.Engine.Logger == nil {
		cfg.Engine.Logger = cfg.Logger
	}
	rt := &inprocess.Runtime{}
	eng := engine.New(st, profiles, rt, cfg.Engine)
	rt.Attach = eng.Attach
	api := &httpapi.Server{Engine: eng, Token: cfg.Token, Backend: "tars", Version: Version, Stream: cfg.Stream, Logger: cfg.Logger}
	return &App{Engine: eng, Handler: api.Handler(), Runtime: rt, store: st}
}

// Start runs the engine's loops.
func (a *App) Start() { a.Engine.Start() }

// Close stops the engine and closes the store.
func (a *App) Close() {
	a.Engine.Stop()
	a.store.Close()
}
