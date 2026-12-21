package hands

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/b0bby31/tars/internal/mcpserver"
)

type runCommandArgs struct {
	Command        string `json:"command" jsonschema:"Bash command to execute inside the sandbox workspace"`
	Cwd            string `json:"cwd,omitempty" jsonschema:"Optional working directory relative to workspace root"`
	TimeoutSeconds *int   `json:"timeout_seconds,omitempty" jsonschema:"Optional command timeout in seconds"`
}

type readFileArgs struct {
	Path      string `json:"path" jsonschema:"Path to the file inside the sandbox workspace"`
	StartLine *int   `json:"start_line,omitempty" jsonschema:"Optional 1-based start line"`
	EndLine   *int   `json:"end_line,omitempty" jsonschema:"Optional 1-based inclusive end line"`
}

type writeFileArgs struct {
	Path    string `json:"path" jsonschema:"Path to write inside the sandbox workspace"`
	Content string `json:"content" jsonschema:"Full file contents to write"`
}

type editFileArgs struct {
	Path        string `json:"path" jsonschema:"Path to edit inside the sandbox workspace"`
	Target      string `json:"target" jsonschema:"Exact substring to replace"`
	Replacement string `json:"replacement" jsonschema:"Replacement string"`
}

type publishArtifactArgs struct {
	Path     string `json:"path" jsonschema:"Path of the file inside the sandbox workspace"`
	Name     string `json:"name,omitempty" jsonschema:"File name shown to the user (default: the file's own name)"`
	MimeType string `json:"mime_type,omitempty" jsonschema:"Media type (default: guessed from the name)"`
}

type listFilesArgs struct {
	Path     string `json:"path,omitempty" jsonschema:"Optional directory path inside the sandbox workspace"`
	MaxDepth *int   `json:"max_depth,omitempty" jsonschema:"Maximum directory recursion depth (default 4)"`
}

type searchFilesArgs struct {
	Pattern string `json:"pattern" jsonschema:"Regex pattern to search for"`
	Path    string `json:"path,omitempty" jsonschema:"Optional path inside the sandbox workspace"`
}

// NewMCPServer registers the workspace-confined execution tools on an MCP server:
// all six on writable Hands, only read_file, list_files and search_files when
// cfg.ReadOnly is set; and publish_artifact where artifacts can be kept.
func NewMCPServer(cfg Config, tools *Tools) *mcp.Server {
	server := mcp.NewServer(
		&mcp.Implementation{
			Name:    "tars-hands",
			Version: "v2.0.0",
		},
		&mcp.ServerOptions{
			Instructions: serverInstructions(cfg),
		},
	)

	mcp.AddTool(server, &mcp.Tool{
		Name:        "read_file",
		Description: "Read a UTF-8 file inside the sandbox workspace.",
	}, func(_ context.Context, _ *mcp.CallToolRequest, args readFileArgs) (*mcp.CallToolResult, any, error) {
		out, err := tools.ReadFile(args.Path, args.StartLine, args.EndLine)
		if err != nil {
			return nil, nil, err
		}
		return textResult(out), nil, nil
	})

	// Mutating tools exist only on writable Hands. On read-only templates they
	// are not even advertised, and Tools rejects them as a second line of defense.
	if !cfg.ReadOnly {
		mcp.AddTool(server, &mcp.Tool{
			Name:        "run_command",
			Description: "Execute a bash command inside the sandbox workspace.",
		}, func(ctx context.Context, _ *mcp.CallToolRequest, args runCommandArgs) (*mcp.CallToolResult, any, error) {
			res, err := tools.RunCommand(ctx, args.Command, args.Cwd, args.TimeoutSeconds)
			if err != nil {
				return nil, nil, err
			}
			return jsonTextResult(res)
		})

		mcp.AddTool(server, &mcp.Tool{
			Name:        "write_file",
			Description: "Write or overwrite a file inside the sandbox workspace.",
		}, func(_ context.Context, _ *mcp.CallToolRequest, args writeFileArgs) (*mcp.CallToolResult, any, error) {
			out, err := tools.WriteFile(args.Path, args.Content)
			if err != nil {
				return nil, nil, err
			}
			return textResult(out), nil, nil
		})

		mcp.AddTool(server, &mcp.Tool{
			Name:        "edit_file",
			Description: "Replace exact text occurrences in a file inside the sandbox workspace.",
		}, func(_ context.Context, _ *mcp.CallToolRequest, args editFileArgs) (*mcp.CallToolResult, any, error) {
			out, err := tools.EditFile(args.Path, args.Target, args.Replacement)
			if err != nil {
				return nil, nil, err
			}
			return textResult(out), nil, nil
		})
	}

	mcp.AddTool(server, &mcp.Tool{
		Name:        "list_files",
		Description: "List files inside the sandbox workspace (excluding .git).",
	}, func(_ context.Context, _ *mcp.CallToolRequest, args listFilesArgs) (*mcp.CallToolResult, any, error) {
		files, err := tools.ListFiles(args.Path, args.MaxDepth)
		if err != nil {
			return nil, nil, err
		}
		return jsonTextResult(files)
	})

	mcp.AddTool(server, &mcp.Tool{
		Name:        "search_files",
		Description: "Search workspace files using a regex pattern (excluding .git).",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args searchFilesArgs) (*mcp.CallToolResult, any, error) {
		out, err := tools.SearchFiles(ctx, args.Pattern, args.Path)
		if err != nil {
			return nil, nil, err
		}
		return textResult(out), nil, nil
	})

	// Publishing changes nothing in the workspace, so read-only Hands has it
	// too. It exists only where the session can keep artifacts.
	if tools.Artifacts != nil {
		mcp.AddTool(server, &mcp.Tool{
			Name: "publish_artifact",
			Description: "Keep a workspace file (a report, screenshot, trace, diff) as a downloadable artifact of this session. " +
				"Returns its artifact id and download path.",
		}, func(ctx context.Context, _ *mcp.CallToolRequest, args publishArtifactArgs) (*mcp.CallToolResult, any, error) {
			out, err := tools.PublishArtifact(ctx, args.Path, args.Name, args.MimeType)
			if err != nil {
				return nil, nil, err
			}
			return jsonTextResult(out)
		})
	}

	return server
}

// NewHTTPHandler builds the HTTP mux serving /healthz and the stateless Streamable HTTP MCP endpoint.
func NewHTTPHandler(cfg Config, tools *Tools) http.Handler {
	return NewHTTPHandlerWith(cfg, tools, nil)
}

// NewHTTPHandlerWith also serves the prepare endpoint when prepare is set.
func NewHTTPHandlerWith(cfg Config, tools *Tools, prepare http.Handler) http.Handler {
	server := NewMCPServer(cfg, tools)
	mcpHandler := mcpserver.NewStatelessHandler(server)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", mcpserver.HealthzHandler)
	mux.Handle(cfg.MCPPath, mcpHandler)
	if prepare != nil {
		mux.Handle("POST "+PreparePath, prepare)
	}
	return mux
}

func textResult(text string) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		Content: []mcp.Content{
			&mcp.TextContent{Text: text},
		},
	}
}

func jsonTextResult(v any) (*mcp.CallToolResult, any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, nil, fmt.Errorf("marshal tool result: %w", err)
	}
	return textResult(string(raw)), nil, nil
}

func serverInstructions(cfg Config) string {
	if cfg.ReadOnly {
		return fmt.Sprintf(
			"Read-only execution sandbox exposing workspace-confined file read and search tools. "+
				"Writes and shell commands are disabled. Primary repository path: %s.",
			cfg.RepoDir,
		)
	}
	return fmt.Sprintf(
		"Execution sandbox exposing workspace-confined shell, file, and search tools. Primary repository path: %s.",
		cfg.RepoDir,
	)
}
