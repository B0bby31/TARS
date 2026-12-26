package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	store "github.com/b0bby31/tars/internal/taskstore"
)

const (
	maxMCPLogBytes        = 64 << 10 // 64 KiB per get_task_logs call
	defaultWaitSeconds    = 300
	defaultLogTailLines   = int64(200)
	maxWaitTaskIDs        = 50
	maxWaitTimeoutSeconds = 3600
)

// MCPService defines the orchestrator operations exposed over Streamable HTTP /mcp.
type MCPService interface {
	TaskService
	ProfileLister
	ParentTokenVerifier
	SpawnChildTask(ctx context.Context, parentTaskID string, req SubmitTaskRequest) (*store.Task, error)
	WaitForTasks(ctx context.Context, caller *MCPCaller, taskIDs []string, timeout time.Duration) (*WaitForTasksResult, error)
	AuthorizeTaskAccess(ctx context.Context, caller *MCPCaller, taskID string) (*store.Task, error)
}

type listProfilesArgs struct{}

type spawnTaskArgs struct {
	Profile        string  `json:"profile" jsonschema:"Target AgentProfile name to spawn"`
	Prompt         string  `json:"prompt" jsonschema:"Task prompt for the spawned agent"`
	BranchPrefix   *string `json:"branch_prefix,omitempty" jsonschema:"Optional branch prefix (defaults to feat)"`
	RepoURL        string  `json:"repo_url,omitempty" jsonschema:"Optional repository URL override (not supported until Milestone 5)"`
	TimeoutSeconds *int    `json:"timeout_seconds,omitempty" jsonschema:"Optional task timeout in seconds (30..7200)"`
}

type taskIDArgs struct {
	TaskID string `json:"task_id" jsonschema:"Target task ID"`
}

type waitForTasksArgs struct {
	TaskIDs        []string `json:"task_ids" jsonschema:"List of task IDs to wait on"`
	TimeoutSeconds *int     `json:"timeout_seconds,omitempty" jsonschema:"Optional wait timeout in seconds (1..3600, default 300)"`
}

type getTaskLogsArgs struct {
	TaskID    string `json:"task_id" jsonschema:"Target task ID"`
	TailLines *int64 `json:"tail_lines,omitempty" jsonschema:"Optional number of trailing log lines to return (default 200)"`
}

// NewOrchestratorMCPServer registers the TARS orchestration tools exposed at /mcp.
func NewOrchestratorMCPServer(svc MCPService) *mcp.Server {
	server := mcp.NewServer(
		&mcp.Implementation{
			Name:    "tars-orchestrator",
			Version: "v2.0.0",
		},
		&mcp.ServerOptions{
			Instructions: "Coordinate child tasks strictly through list_profiles, spawn_task, get_task, wait_for_tasks, get_task_logs, and cancel_task.",
		},
	)

	mcp.AddTool(server, &mcp.Tool{
		Name:        "list_profiles",
		Description: "Discover runnable AgentProfiles permitted for this caller.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, _ listProfilesArgs) (*mcp.CallToolResult, any, error) {
		caller, ok := mcpCallerFromContext(ctx)
		if !ok {
			return nil, nil, errors.New("unauthorized MCP caller")
		}
		if !svc.ProfilesSynced() {
			return nil, nil, ErrProfilesNotSynced
		}
		all := svc.ListProfiles()
		if caller.IsAdmin {
			return mcpJSONResult(map[string]any{"profiles": all})
		}
		var allowed []string
		if caller.ParentSpec != nil && caller.ParentSpec.Orchestration != nil {
			allowed = caller.ParentSpec.Orchestration.AllowedChildProfiles
		}
		filtered := make([]ProfileInfo, 0, len(all))
		for _, p := range all {
			if !p.Runnable {
				continue
			}
			if !slices.Contains(allowed, p.Name) {
				continue
			}
			if p.Orchestration != nil && p.Orchestration.AllowSpawn {
				continue
			}
			filtered = append(filtered, p)
		}
		return mcpJSONResult(map[string]any{"profiles": filtered})
	})

	mcp.AddTool(server, &mcp.Tool{
		Name:        "spawn_task",
		Description: "Enqueue an asynchronous child task using an allowed AgentProfile.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args spawnTaskArgs) (*mcp.CallToolResult, any, error) {
		caller, ok := mcpCallerFromContext(ctx)
		if !ok {
			return nil, nil, errors.New("unauthorized MCP caller")
		}
		branchPrefix, err := validateTaskRequest(&TaskRequest{
			Prompt:         args.Prompt,
			BranchPrefix:   args.BranchPrefix,
			TimeoutSeconds: args.TimeoutSeconds,
			Profile:        args.Profile,
			RepoURL:        args.RepoURL,
		})
		if err != nil {
			return nil, nil, err
		}
		req := SubmitTaskRequest{
			Prompt:         args.Prompt,
			BranchPrefix:   branchPrefix,
			TimeoutSeconds: args.TimeoutSeconds,
			Profile:        args.Profile,
			RepoURL:        args.RepoURL,
		}
		var task *store.Task
		if caller.IsAdmin {
			task, err = svc.SubmitTask(ctx, req)
		} else {
			task, err = svc.SpawnChildTask(ctx, caller.ParentTaskID, req)
		}
		if err != nil {
			return nil, nil, err
		}
		return mcpJSONResult(task)
	})

	mcp.AddTool(server, &mcp.Tool{
		Name:        "get_task",
		Description: "Inspect status, metadata, and validated result_json of a task.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args taskIDArgs) (*mcp.CallToolResult, any, error) {
		caller, ok := mcpCallerFromContext(ctx)
		if !ok {
			return nil, nil, errors.New("unauthorized MCP caller")
		}
		taskID := strings.TrimSpace(args.TaskID)
		if taskID == "" {
			return nil, nil, errors.New("task_id must not be empty")
		}
		task, err := svc.AuthorizeTaskAccess(ctx, caller, taskID)
		if err != nil {
			return nil, nil, err
		}
		return mcpJSONResult(task)
	})

	mcp.AddTool(server, &mcp.Tool{
		Name:        "wait_for_tasks",
		Description: "Wait for one or more spawned tasks to reach terminal states or until timeout_seconds elapses.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args waitForTasksArgs) (*mcp.CallToolResult, any, error) {
		caller, ok := mcpCallerFromContext(ctx)
		if !ok {
			return nil, nil, errors.New("unauthorized MCP caller")
		}
		if len(args.TaskIDs) == 0 || len(args.TaskIDs) > maxWaitTaskIDs {
			return nil, nil, fmt.Errorf("task_ids must contain between 1 and %d entries", maxWaitTaskIDs)
		}
		timeoutSec := defaultWaitSeconds
		if args.TimeoutSeconds != nil {
			if *args.TimeoutSeconds < 1 || *args.TimeoutSeconds > maxWaitTimeoutSeconds {
				return nil, nil, fmt.Errorf("timeout_seconds must be between 1 and %d", maxWaitTimeoutSeconds)
			}
			timeoutSec = *args.TimeoutSeconds
		}
		res, err := svc.WaitForTasks(ctx, caller, args.TaskIDs, time.Duration(timeoutSec)*time.Second)
		if err != nil {
			return nil, nil, err
		}
		return mcpJSONResult(res)
	})

	mcp.AddTool(server, &mcp.Tool{
		Name:        "get_task_logs",
		Description: "Read bounded snapshot logs from a task (archived in PostgreSQL once complete).",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args getTaskLogsArgs) (*mcp.CallToolResult, any, error) {
		caller, ok := mcpCallerFromContext(ctx)
		if !ok {
			return nil, nil, errors.New("unauthorized MCP caller")
		}
		taskID := strings.TrimSpace(args.TaskID)
		if taskID == "" {
			return nil, nil, errors.New("task_id must not be empty")
		}
		tail := defaultLogTailLines
		if args.TailLines != nil {
			if *args.TailLines < 0 {
				return nil, nil, errors.New("tail_lines must be non-negative")
			}
			tail = *args.TailLines
		}
		if _, err := svc.AuthorizeTaskAccess(ctx, caller, taskID); err != nil {
			return nil, nil, err
		}
		logs, err := svc.SnapshotLogs(ctx, taskID, &tail)
		if err != nil {
			return nil, nil, err
		}
		if len(logs) > maxMCPLogBytes {
			clipped := logs[len(logs)-maxMCPLogBytes:]
			for len(clipped) > 0 && !utf8.RuneStart(clipped[0]) {
				clipped = clipped[1:]
			}
			logs = "[logs truncated to last 64KiB]\n" + clipped
		}
		return mcpTextResult(logs), nil, nil
	})

	mcp.AddTool(server, &mcp.Tool{
		Name:        "cancel_task",
		Description: "Cancel an active task and clean up its Brain and Hands resources.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args taskIDArgs) (*mcp.CallToolResult, any, error) {
		caller, ok := mcpCallerFromContext(ctx)
		if !ok {
			return nil, nil, errors.New("unauthorized MCP caller")
		}
		taskID := strings.TrimSpace(args.TaskID)
		if taskID == "" {
			return nil, nil, errors.New("task_id must not be empty")
		}
		if _, err := svc.AuthorizeTaskAccess(ctx, caller, taskID); err != nil {
			return nil, nil, err
		}
		task, err := svc.CancelTask(ctx, taskID)
		if err != nil {
			return nil, nil, err
		}
		return mcpJSONResult(task)
	})

	return server
}

func mcpTextResult(text string) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		Content: []mcp.Content{
			&mcp.TextContent{Text: text},
		},
	}
}

func mcpJSONResult(v any) (*mcp.CallToolResult, any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, nil, fmt.Errorf("marshal tool result: %w", err)
	}
	return mcpTextResult(string(raw)), nil, nil
}
