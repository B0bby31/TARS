package fakeharness

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type headerTransport struct {
	headers map[string]string
	base    http.RoundTripper
}

func (t headerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	for k, v := range t.headers {
		req.Header.Set(k, v)
	}
	return t.base.RoundTrip(req)
}

// callMCP calls one tool on a session's MCP server, as a harness would.
func (h *harness) callMCP(ctx context.Context, s *session, call MCPCall) (output string, failed bool, err error) {
	s.mu.Lock()
	var server *mcpServer
	for i := range s.MCP {
		if s.MCP[i].Name == call.Server {
			server = &s.MCP[i]
		}
	}
	s.mu.Unlock()
	if server == nil {
		return "", true, fmt.Errorf("the session has no MCP server named %q", call.Server)
	}

	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	var transport mcp.Transport
	switch {
	case server.Type == "http":
		headers := map[string]string{}
		for _, hd := range server.Headers {
			headers[hd.Name] = hd.Value
		}
		transport = &mcp.StreamableClientTransport{
			Endpoint:             server.URL,
			HTTPClient:           &http.Client{Transport: headerTransport{headers: headers, base: http.DefaultTransport}},
			DisableStandaloneSSE: true,
		}
	case server.Command != "":
		cmd := exec.CommandContext(ctx, server.Command, server.Args...)
		cmd.Env = os.Environ()
		for _, e := range server.Env {
			cmd.Env = append(cmd.Env, e.Name+"="+e.Value)
		}
		cmd.Stderr = h.opts.Log
		transport = &mcp.CommandTransport{Command: cmd}
	default:
		return "", true, fmt.Errorf("MCP server %q has unsupported type %q", call.Server, server.Type)
	}

	client := mcp.NewClient(&mcp.Implementation{Name: "tars-fake-harness", Version: Version}, nil)
	cs, err := client.Connect(ctx, transport, nil)
	if err != nil {
		return "", true, fmt.Errorf("connect: %w", err)
	}
	defer cs.Close()

	var args any = map[string]any{}
	if len(call.Args) > 0 {
		args = json.RawMessage(call.Args)
	}
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: call.Tool, Arguments: args})
	if err != nil {
		return "", true, err
	}
	var parts []string
	for _, c := range res.Content {
		if text, ok := c.(*mcp.TextContent); ok {
			parts = append(parts, text.Text)
		}
	}
	return strings.Join(parts, "\n"), res.IsError, nil
}
