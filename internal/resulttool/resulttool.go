// Package resulttool is the small MCP server through which an agent hands
// in a structured result. The harness starts it as a child process on its
// standard streams; a valid result goes to the relay over a local socket.
package resulttool

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

const (
	// ServerName is the name the MCP server is listed under in session/new.
	ServerName = "tars-result"
	// ToolName is the tool the agent calls.
	ToolName = "submit_result"
	// EnvSchema holds the profile's outputSchema, as JSON.
	EnvSchema = "TARS_OUTPUT_SCHEMA"
	// EnvSocket holds the path of the relay's result socket.
	EnvSocket = "TARS_RESULT_SOCKET"
	// MaxResult bounds one result.
	MaxResult = 4 << 20
)

// Compile parses a JSON schema for validating results.
func Compile(schema json.RawMessage) (*jsonschema.Schema, error) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(schema))
	if err != nil {
		return nil, fmt.Errorf("the output schema is not JSON: %w", err)
	}
	c := jsonschema.NewCompiler()
	if err := c.AddResource("schema.json", doc); err != nil {
		return nil, err
	}
	return c.Compile("schema.json")
}

// Validate checks a result against a compiled schema.
func Validate(schema *jsonschema.Schema, result json.RawMessage) error {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(result))
	if err != nil {
		return fmt.Errorf("the result is not JSON: %w", err)
	}
	return schema.Validate(doc)
}

// Main serves the tool on standard input and output until the harness
// closes them.
func Main(ctx context.Context) error {
	raw := os.Getenv(EnvSchema)
	socket := os.Getenv(EnvSocket)
	if raw == "" || socket == "" {
		return fmt.Errorf("%s and %s must be set", EnvSchema, EnvSocket)
	}
	schema, err := Compile(json.RawMessage(raw))
	if err != nil {
		return err
	}
	// The tool's input schema is the output schema itself, so the agent is
	// shown exactly what is expected. MCP wants an object at the top.
	var input map[string]any
	if err := json.Unmarshal([]byte(raw), &input); err != nil {
		return fmt.Errorf("the output schema must be an object: %w", err)
	}
	if _, ok := input["type"]; !ok {
		input["type"] = "object"
	}
	server := mcp.NewServer(&mcp.Implementation{Name: ServerName, Version: "1"}, nil)
	server.AddTool(&mcp.Tool{
		Name:        ToolName,
		Description: "Hand in the final result of this task. Call it once, when the work is done, with arguments that match the schema. A call that does not match is rejected with the reason and can be repeated.",
		InputSchema: input,
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		answer := func(text string, isError bool) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}}, IsError: isError}, nil
		}
		args := json.RawMessage(req.Params.Arguments)
		if len(args) == 0 {
			args = json.RawMessage(`{}`)
		}
		if err := Validate(schema, args); err != nil {
			return answer("The result does not match the required schema:\n"+err.Error(), true)
		}
		if err := Send(ctx, socket, args); err != nil {
			return answer("The result could not be recorded: "+err.Error(), true)
		}
		return answer("The result was recorded.", false)
	})
	return server.Run(ctx, &mcp.StdioTransport{})
}

// Send hands a result to the relay listening on socket and waits for it to
// be taken.
func Send(ctx context.Context, socket string, result json.RawMessage) error {
	if len(result) > MaxResult {
		return fmt.Errorf("the result is larger than %d bytes", MaxResult)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, result); err != nil {
		return err
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", socket)
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	compact.WriteByte('\n')
	if _, err := conn.Write(compact.Bytes()); err != nil {
		return err
	}
	reply, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return err
	}
	if reply = strings.TrimSpace(reply); reply != "ok" {
		return errors.New(reply)
	}
	return nil
}

// Listen accepts results on a unix socket at path and passes each to take,
// until ctx is done. The socket is private to this user.
func Listen(ctx context.Context, path string, take func(json.RawMessage) error) error {
	_ = os.Remove(path)
	var lc net.ListenConfig
	l, err := lc.Listen(ctx, "unix", path)
	if err != nil {
		return err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		l.Close()
		return err
	}
	go func() {
		<-ctx.Done()
		l.Close()
		_ = os.Remove(path)
	}()
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
				r := bufio.NewReaderSize(conn, 64<<10)
				var line []byte
				for {
					chunk, err := r.ReadSlice('\n')
					line = append(line, chunk...)
					if len(line) > MaxResult+1 {
						fmt.Fprintln(conn, "the result is too large")
						return
					}
					if err == nil {
						break
					}
					if !errors.Is(err, bufio.ErrBufferFull) {
						return
					}
				}
				line = bytes.TrimSpace(line)
				if !json.Valid(line) {
					fmt.Fprintln(conn, "the result is not JSON")
					return
				}
				if err := take(line); err != nil {
					fmt.Fprintln(conn, strings.ReplaceAll(err.Error(), "\n", " "))
					return
				}
				fmt.Fprintln(conn, "ok")
			}()
		}
	}()
	return nil
}
