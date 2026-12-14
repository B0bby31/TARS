package fakeagy

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/b0bby31/tars/pkg/contract"
)

// runner executes a Script against the MCP servers in an mcp_config.json.
type runner struct {
	mcpCfg     contract.MCPConfig
	httpClient *http.Client
	stdout     io.Writer

	sessions map[string]*mcp.ClientSession
}

func newRunner(mcpCfg contract.MCPConfig, stdout io.Writer) *runner {
	return &runner{
		mcpCfg:     mcpCfg,
		httpClient: &http.Client{},
		stdout:     stdout,
		sessions:   make(map[string]*mcp.ClientSession),
	}
}

func (r *runner) close() {
	for _, s := range r.sessions {
		_ = s.Close()
	}
}

// run executes every step, then prints the result. It does not apply ExitCode.
// Cancellation is checked before every step and before the result, so a
// SIGTERM or print timeout is never masked by the script's own exit code.
func (r *runner) run(ctx context.Context, s Script) error {
	for i, st := range s.Steps {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("before step %d (%s): %w", i, describe(st), err)
		}
		if err := r.step(ctx, st); err != nil {
			return fmt.Errorf("step %d (%s): %w", i, describe(st), err)
		}
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("before result: %w", err)
	}
	if len(s.Result) > 0 {
		if _, err := fmt.Fprintf(r.stdout, "%s\n", compactJSON(s.Result)); err != nil {
			return fmt.Errorf("write result: %w", err)
		}
	}
	return nil
}

func (r *runner) step(ctx context.Context, st Step) error {
	switch st.Op {
	case OpLog:
		_, err := fmt.Fprintln(r.stdout, st.Text)
		return err
	case OpRaw:
		b, err := base64.StdEncoding.DecodeString(st.Base64)
		if err != nil {
			return err
		}
		_, err = r.stdout.Write(b)
		return err
	case OpSleep:
		d, err := time.ParseDuration(st.Duration)
		if err != nil {
			return err
		}
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			return nil
		}
	case OpCall:
		return r.call(ctx, st)
	case OpListTools:
		return r.listTools(ctx, st)
	default:
		return fmt.Errorf("unknown op %q", st.Op)
	}
}

func (r *runner) call(ctx context.Context, st Step) error {
	sess, err := r.session(ctx, st.Server)
	if err != nil {
		return err
	}

	var args any
	if st.Args != nil {
		args = st.Args
	}
	res, callErr := sess.CallTool(ctx, &mcp.CallToolParams{Name: st.Tool, Arguments: args})
	if callErr != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	// failed means the server answered with an error. Anything else that
	// prevented an answer (HTTP errors from the router, dropped connections)
	// fails the step even when ExpectError is set.
	var text string
	var failed bool
	switch {
	case callErr == nil:
		text = contentText(res.Content)
		failed = res.IsError
	case isServerError(callErr):
		text = callErr.Error()
		failed = true
	default:
		return fmt.Errorf("transport error: %w", callErr)
	}

	switch {
	case st.ExpectError && !failed:
		return fmt.Errorf("expected tool error, got success: %s", truncate(text))
	case !st.ExpectError && failed:
		return fmt.Errorf("tool failed: %s", truncate(text))
	}
	if st.ExpectContains != "" && !strings.Contains(text, st.ExpectContains) {
		return fmt.Errorf("output does not contain %q: %s", st.ExpectContains, truncate(text))
	}
	if st.Print {
		if _, err := fmt.Fprintln(r.stdout, text); err != nil {
			return err
		}
	}
	return nil
}

func (r *runner) listTools(ctx context.Context, st Step) error {
	sess, err := r.session(ctx, st.Server)
	if err != nil {
		return err
	}
	var names []string
	for tool, err := range sess.Tools(ctx, nil) {
		if err != nil {
			return fmt.Errorf("list tools: %w", err)
		}
		names = append(names, tool.Name)
	}
	slices.Sort(names)

	var missing []string
	for _, want := range st.ExpectTools {
		if !slices.Contains(names, want) {
			missing = append(missing, want)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing tools %v (have %v)", missing, names)
	}
	if st.Print {
		if _, err := fmt.Fprintf(r.stdout, "tools[%s]: %s\n", serverName(st.Server), strings.Join(names, ",")); err != nil {
			return err
		}
	}
	return nil
}

// session connects to the named server on first use and reuses the session.
func (r *runner) session(ctx context.Context, server string) (*mcp.ClientSession, error) {
	name := serverName(server)
	if s, ok := r.sessions[name]; ok {
		return s, nil
	}
	srv, ok := r.mcpCfg.MCPServers[name]
	if !ok {
		return nil, fmt.Errorf("mcp server %q not in mcp_config.json", name)
	}

	httpClient := *r.httpClient
	httpClient.Transport = headerTransport{base: r.httpClient.Transport, headers: srv.Headers}

	client := mcp.NewClient(&mcp.Implementation{Name: "fake-agy", Version: "e2e"}, nil)
	sess, err := client.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint:             srv.ServerURL,
		HTTPClient:           &httpClient,
		DisableStandaloneSSE: true,
	}, nil)
	if err != nil {
		return nil, fmt.Errorf("connect to mcp server %q at %s: %w", name, srv.ServerURL, err)
	}
	r.sessions[name] = sess
	return sess, nil
}

// headerTransport adds the static mcp_config.json headers (X-Sandbox-*) to every request.
type headerTransport struct {
	base    http.RoundTripper
	headers map[string]string
}

func (t headerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	if len(t.headers) == 0 {
		return base.RoundTrip(req)
	}
	req = req.Clone(req.Context())
	for k, v := range t.headers {
		req.Header.Set(k, v)
	}
	return base.RoundTrip(req)
}

// isServerError reports whether err is a JSON-RPC error the MCP server sent
// (e.g. unknown tool, invalid params). The SDK also wraps client-side
// transport failures in jsonrpc.Error, using implementation-defined codes in
// the -32000..-32099 range (e.g. -32005 "rejected by transport" for an HTTP
// 502 from sandbox-router), so only the predefined JSON-RPC 2.0 codes count.
func isServerError(err error) bool {
	var rpcErr *jsonrpc.Error
	if !errors.As(err, &rpcErr) {
		return false
	}
	switch rpcErr.Code {
	case jsonrpc.CodeParseError, jsonrpc.CodeInvalidRequest, jsonrpc.CodeMethodNotFound,
		jsonrpc.CodeInvalidParams, jsonrpc.CodeInternalError:
		return true
	default:
		return false
	}
}

func contentText(content []mcp.Content) string {
	var parts []string
	for _, c := range content {
		if tc, ok := c.(*mcp.TextContent); ok {
			parts = append(parts, tc.Text)
		}
	}
	return strings.Join(parts, "\n")
}

func serverName(s string) string {
	if s == "" {
		return DefaultServer
	}
	return s
}

func describe(st Step) string {
	switch st.Op {
	case OpCall:
		return fmt.Sprintf("call %s/%s", serverName(st.Server), st.Tool)
	case OpListTools:
		return fmt.Sprintf("list_tools %s", serverName(st.Server))
	default:
		return string(st.Op)
	}
}

func truncate(s string) string {
	const limit = 512
	if len(s) <= limit {
		return s
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "...(truncated)"
}

func compactJSON(raw []byte) string {
	var b bytes.Buffer
	// raw was validated by Script.Validate; fall back to the input on error.
	if err := json.Compact(&b, raw); err != nil {
		return string(raw)
	}
	return b.String()
}
