// Package controlmcp is the control plane as an MCP server, for agents
// that delegate work: the tools a Meta-Orchestrator has instead of Hands.
// Each tool wraps the engine operation the HTTP API uses, limited to the
// calling session's own children.
package controlmcp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/pkg/api"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// ServerName is the name of the control plane among a session's MCP servers.
const ServerName = "tars"

// Path is where the server is mounted on the API's port.
const Path = "/mcp"

const (
	defaultWait = 5 * time.Minute
	maxWait     = 30 * time.Minute
	defaultTail = 200
	maxLogBytes = 256 << 10
	// maxBody bounds a request: a tool call carries a prompt at most.
	maxBody = 4 << 20
)

// Server serves the control-plane tools.
type Server struct {
	Engine *engine.Engine
	// Logs reads a session's sandbox logs; nil where there are none.
	Logs    func(ctx context.Context, sessionID string, tail *int64, follow bool) (io.ReadCloser, error)
	Version string
	Logger  *slog.Logger
}

func (s *Server) log() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return slog.Default()
}

type callerKey struct{}

// Handler authenticates each request as one parent session and serves MCP
// over streamable HTTP. It keeps no state between requests, so any replica
// answers.
func (s *Server) Handler() http.Handler {
	server := s.server()
	inner := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{
		Stateless: true,
		// The caller is an agent in a sandbox, which is not trusted with
		// the orchestrator's memory. The SDK's default, said out loud.
		MaxRequestBodyBytes: maxBody,
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !ok || !strings.EqualFold(scheme, "Bearer") {
			token = ""
		}
		caller, err := s.Engine.Authenticate(r.Context(), strings.TrimSpace(token))
		if err != nil {
			status := http.StatusInternalServerError
			var ee *engine.Error
			if errors.As(err, &ee) {
				status = ee.Status
			}
			if status == http.StatusUnauthorized {
				w.Header().Set("WWW-Authenticate", `Bearer realm="tars-mcp"`)
			}
			http.Error(w, http.StatusText(status), status)
			return
		}
		inner.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), callerKey{}, caller)))
	})
}

// waitFor is how long wait_for_runs waits when asked for seconds.
func waitFor(seconds int64) time.Duration {
	if seconds <= 0 {
		return defaultWait
	}
	// Capped before it is multiplied, which a large number would not survive.
	return time.Duration(min(seconds, int64(maxWait/time.Second))) * time.Second
}

type noArgs struct{}

type spawnArgs struct {
	Profile        string `json:"profile" jsonschema:"Name of the profile to run, from list_profiles"`
	Prompt         string `json:"prompt" jsonschema:"The task for the child, as its first user message"`
	Harness        string `json:"harness,omitempty" jsonschema:"Harness for the child session; omitted, inherits from parent"`
	Model          string `json:"model,omitempty" jsonschema:"Model ID for the child session; omitted, inherits from parent when using the same harness"`
	IdleTTLSeconds *int64 `json:"idleTtlSeconds,omitempty" jsonschema:"Seconds the child stays open after a run; 0 closes it when its run ends. Capped by the profile"`
	WorkspaceID    string `json:"workspaceId,omitempty" jsonschema:"Workspace the child works on; omitted, the default workspace if its profile takes one"`
	Ref            string `json:"ref,omitempty" jsonschema:"Branch, tag or commit the child starts from; needs workspaceId"`
}

type sessionArgs struct {
	SessionID string `json:"sessionId" jsonschema:"A child session's id, from spawn_session"`
}

type getArgs struct {
	SessionID string `json:"sessionId" jsonschema:"A child session's id, from spawn_session"`
	RunID     string `json:"runId,omitempty" jsonschema:"A run of that session; omitted, its latest run"`
}

type runRef struct {
	SessionID string `json:"sessionId"`
	RunID     string `json:"runId,omitempty"`
}

type waitArgs struct {
	Runs           []runRef `json:"runs,omitempty" jsonschema:"Runs to wait for, each a sessionId and optionally a runId; omitted, the latest run of every child"`
	TimeoutSeconds int64    `json:"timeoutSeconds,omitempty" jsonschema:"Longest time to wait; default 300, at most 1800. Call again if done is false"`
}

type logsArgs struct {
	SessionID string `json:"sessionId" jsonschema:"A child session's id, from spawn_session"`
	TailLines *int64 `json:"tailLines,omitempty" jsonschema:"Number of trailing lines; default 200"`
}

type answer struct {
	InterruptID string `json:"interruptId"`
	Status      string `json:"status,omitempty" jsonschema:"resolved (default) or cancelled; cancelled abandons the child's turn"`
	Payload     any    `json:"payload,omitempty" jsonschema:"The answer, matching the interrupt's responseSchema; required when resolved"`
}

type resolveArgs struct {
	SessionID string   `json:"sessionId" jsonschema:"A child session's id, from spawn_session"`
	Answers   []answer `json:"answers" jsonschema:"One answer for every pending interrupt of the child"`
}

// runReport is what a parent needs to know of a child's run.
type runReport struct {
	SessionID     string                 `json:"sessionId"`
	SessionStatus api.SessionStatus      `json:"sessionStatus"`
	Run           *api.Run               `json:"run"`
	Interrupts    []api.PendingInterrupt `json:"pendingInterrupts,omitempty"`
	Workspace     *api.SessionWorkspace  `json:"workspace,omitempty"`
	Error         string                 `json:"sessionError,omitempty"`
}

func report(st engine.ChildStatus) runReport {
	out := runReport{SessionID: st.Session.ID, SessionStatus: st.Session.Status, Workspace: st.Session.Workspace, Error: st.Session.ErrorMessage}
	if st.Run != nil {
		run := engine.RunView(st.Run)
		out.Run = &run
	}
	for _, i := range st.Interrupts {
		out.Interrupts = append(out.Interrupts, api.PendingInterrupt{SessionID: i.SessionID, RunID: i.RunID, Interrupt: i.Interrupt})
	}
	return out
}

func result(v any) (*mcp.CallToolResult, any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, nil, err
	}
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}}}, nil, nil
}

// errInternal is what a caller is told of a failure that is not its own:
// the cause, a database's or the cluster's, is for the log and not for an
// agent to read.
var errInternal = errors.New(api.CodeInternalError + ": an unexpected error occurred")

// tool registers a tool whose handler knows its caller.
func tool[A any](server *mcp.Server, log func() *slog.Logger, name, description string, fn func(ctx context.Context, c engine.Caller, args A) (any, error)) {
	mcp.AddTool(server, &mcp.Tool{Name: name, Description: description},
		func(ctx context.Context, _ *mcp.CallToolRequest, args A) (*mcp.CallToolResult, any, error) {
			caller, ok := ctx.Value(callerKey{}).(engine.Caller)
			if !ok {
				return nil, nil, errors.New("UNAUTHENTICATED: the caller is not a session")
			}
			out, err := fn(ctx, caller, args)
			var known *engine.Error
			switch {
			case err == nil:
				return result(out)
			case errors.As(err, &known):
				return nil, nil, known
			}
			if ctx.Err() == nil {
				log().Error("control-plane tool failed", "tool", name, "session", caller.SessionID, "error", err)
			}
			return nil, nil, errInternal
		})
}

func (s *Server) server() *mcp.Server {
	e := s.Engine
	server := mcp.NewServer(&mcp.Implementation{Name: "tars-control-plane", Version: s.Version}, &mcp.ServerOptions{
		Instructions: "Delegate work to child sessions: list_profiles, spawn_session, wait_for_runs, get_session, get_session_logs, " +
			"cancel_session, close_session, resolve_interrupt. A child's structured result is in run.result. Close children you no longer need.",
	})

	tool(server, s.log, "list_profiles", "List the profiles this session may spawn.",
		func(_ context.Context, c engine.Caller, _ noArgs) (any, error) {
			return map[string]any{"profiles": e.ChildProfiles(c)}, nil
		})

	tool(server, s.log, "spawn_session", "Create a child session and start its first run with the prompt. Returns at once; use wait_for_runs for the outcome.",
		func(ctx context.Context, c engine.Caller, a spawnArgs) (any, error) {
			sub, err := e.Spawn(ctx, c, engine.SpawnRequest{
				Profile: a.Profile, Prompt: a.Prompt, Harness: a.Harness, Model: a.Model,
				IdleTTLSeconds: a.IdleTTLSeconds, WorkspaceID: a.WorkspaceID, Ref: a.Ref,
			})
			if err != nil {
				return nil, err
			}
			out := map[string]any{
				"sessionId": sub.Session.ID, "runId": sub.Run.ID, "sessionStatus": sub.Session.Status,
				"harness": sub.Session.Harness, "workspace": sub.Session.Workspace,
			}
			if sub.Session.Model != "" {
				out["model"] = sub.Session.Model
			}
			return out, nil
		})

	tool(server, s.log, "get_session", "Report a child's status and one of its runs (the latest unless runId is given), with the run's result and any pending interrupts.",
		func(ctx context.Context, c engine.Caller, a getArgs) (any, error) {
			st, err := e.ChildStatus(ctx, c, a.SessionID, a.RunID)
			if err != nil {
				return nil, err
			}
			return report(st), nil
		})

	tool(server, s.log, "wait_for_runs", "Block until the given runs have ended, or one of them stops for an interrupt, or the timeout passes. done is false when time ran out.",
		func(ctx context.Context, c engine.Caller, a waitArgs) (any, error) {
			var refs []engine.RunRef
			for _, r := range a.Runs {
				refs = append(refs, engine.RunRef{SessionID: r.SessionID, RunID: r.RunID})
			}
			if len(refs) == 0 {
				children, err := e.Children(ctx, c.SessionID)
				if err != nil {
					return nil, err
				}
				for _, child := range children {
					refs = append(refs, engine.RunRef{SessionID: child.ID})
				}
			}
			states, done, err := e.WaitRuns(ctx, c, refs, waitFor(a.TimeoutSeconds))
			if err != nil {
				return nil, err
			}
			runs := make([]runReport, len(states))
			for i, st := range states {
				runs[i] = report(st)
			}
			return map[string]any{"done": done, "runs": runs}, nil
		})

	tool(server, s.log, "get_session_logs", "Read the recent sandbox logs of a child.",
		func(ctx context.Context, c engine.Caller, a logsArgs) (any, error) {
			if _, err := e.Child(ctx, c, a.SessionID); err != nil {
				return nil, err
			}
			if s.Logs == nil {
				return map[string]any{"sessionId": a.SessionID, "logs": ""}, nil
			}
			tail := int64(defaultTail)
			if a.TailLines != nil {
				if *a.TailLines < 0 {
					return nil, engine.Errorf(http.StatusUnprocessableEntity, api.CodeInvalidInput, "tailLines must not be negative")
				}
				tail = *a.TailLines
			}
			logs, err := s.Logs(ctx, a.SessionID, &tail, false)
			if err != nil {
				return nil, err
			}
			defer logs.Close()
			raw, err := io.ReadAll(io.LimitReader(logs, maxLogBytes))
			if err != nil {
				return nil, err
			}
			return map[string]any{"sessionId": a.SessionID, "logs": string(raw)}, nil
		})

	tool(server, s.log, "cancel_session", "Cancel a child's active run. The child stays open.",
		func(ctx context.Context, c engine.Caller, a sessionArgs) (any, error) {
			sess, run, err := e.CancelChild(ctx, c, a.SessionID)
			if err != nil {
				return nil, err
			}
			return map[string]any{"sessionId": sess.ID, "sessionStatus": sess.Status, "runId": run.ID, "runStatus": run.Status}, nil
		})

	tool(server, s.log, "close_session", "Close a child for good and release its sandbox.",
		func(ctx context.Context, c engine.Caller, a sessionArgs) (any, error) {
			sess, err := e.CloseChild(ctx, c, a.SessionID)
			if err != nil {
				return nil, err
			}
			return map[string]any{"sessionId": sess.ID, "sessionStatus": sess.Status}, nil
		})

	tool(server, s.log, "resolve_interrupt", "Answer a child's pending interrupts, which starts a new run of the child. Only for sessions whose profile allows it.",
		func(ctx context.Context, c engine.Caller, a resolveArgs) (any, error) {
			answers := make([]engine.InterruptAnswer, len(a.Answers))
			for i, ans := range a.Answers {
				answers[i] = engine.InterruptAnswer{InterruptID: ans.InterruptID, Status: ans.Status}
				if ans.Payload != nil {
					raw, err := json.Marshal(ans.Payload)
					if err != nil {
						return nil, err
					}
					answers[i].Payload = raw
				}
			}
			sub, err := e.ResolveChild(ctx, c, a.SessionID, answers)
			if err != nil {
				return nil, err
			}
			return map[string]any{"sessionId": sub.Session.ID, "runId": sub.Run.ID, "sessionStatus": sub.Session.Status}, nil
		})

	return server
}
