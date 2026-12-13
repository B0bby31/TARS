package hands

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   any             `json:"error"`
}

func postMCP(t *testing.T, url, hostHeader string, payload any) rpcResponse {
	t.Helper()
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal RPC payload: %v", err)
	}

	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Host = hostHeader
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s failed: %v", url, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("POST %s status=%d body=%s", url, resp.StatusCode, raw)
	}

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}

	ct := resp.Header.Get("Content-Type")
	var decoded rpcResponse
	if strings.Contains(ct, "application/json") {
		if err := json.Unmarshal(raw, &decoded); err != nil {
			t.Fatalf("decode JSON response: %v (%s)", err, raw)
		}
		return decoded
	}

	scanner := bufio.NewScanner(bytes.NewReader(raw))
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			payloadLine := strings.TrimPrefix(line, "data: ")
			if err := json.Unmarshal([]byte(payloadLine), &decoded); err != nil {
				t.Fatalf("decode SSE data line: %v (%s)", err, payloadLine)
			}
			return decoded
		}
	}
	t.Fatalf("could not parse MCP response (%s): %s", ct, raw)
	return rpcResponse{}
}

func TestHealthzAndMCPTools(t *testing.T) {
	ws := filepath.Join(t.TempDir(), "workspace")
	repo := filepath.Join(ws, "repo")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		WorkspaceRoot:         ws,
		RepoDir:               repo,
		MCPPath:               "/mcp",
		CommandTimeoutSeconds: 30,
		MaxOutputBytes:        65536,
	}
	tools, err := NewTools(cfg)
	if err != nil {
		t.Fatalf("NewTools failed: %v", err)
	}

	srv := httptest.NewServer(NewHTTPHandler(cfg, tools))
	defer srv.Close()

	// 1. /healthz
	healthResp, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz failed: %v", err)
	}
	defer healthResp.Body.Close()
	if healthResp.StatusCode != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", healthResp.StatusCode)
	}
	var healthBody map[string]string
	if err := json.NewDecoder(healthResp.Body).Decode(&healthBody); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(healthBody, map[string]string{"status": "ok"}) {
		t.Fatalf("healthBody = %v", healthBody)
	}

	// Explicitly verify non-localhost Kubernetes SandboxRouter Host headers work.
	k8sHost := "agy-hands-abc.agent-sandboxes.svc.cluster.local:8000"
	mcpURL := srv.URL + "/mcp"

	// 2. initialize
	initRPC := postMCP(t, mcpURL, k8sHost, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": "2025-03-26",
			"capabilities":    map[string]any{},
			"clientInfo":      map[string]any{"name": "test-client", "version": "0.1.0"},
		},
	})
	var initResult struct {
		ServerInfo struct {
			Name string `json:"name"`
		} `json:"serverInfo"`
	}
	if err := json.Unmarshal(initRPC.Result, &initResult); err != nil {
		t.Fatal(err)
	}
	if initResult.ServerInfo.Name != "tars-hands" {
		t.Fatalf("serverInfo.name = %q, want tars-hands", initResult.ServerInfo.Name)
	}

	// 3. tools/list
	listRPC := postMCP(t, mcpURL, k8sHost, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/list",
		"params":  map[string]any{},
	})
	var listResult struct {
		Tools []struct {
			Name string `json:"name"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(listRPC.Result, &listResult); err != nil {
		t.Fatal(err)
	}
	gotTools := map[string]bool{}
	for _, tool := range listResult.Tools {
		gotTools[tool.Name] = true
	}
	wantTools := map[string]bool{
		"run_command":  true,
		"read_file":    true,
		"write_file":   true,
		"edit_file":    true,
		"list_files":   true,
		"search_files": true,
	}
	if !reflect.DeepEqual(gotTools, wantTools) {
		t.Fatalf("tools = %v, want %v", gotTools, wantTools)
	}

	// 4. write_file
	writeRPC := postMCP(t, mcpURL, k8sHost, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "write_file",
			"arguments": map[string]any{
				"path":    "repo/hello.txt",
				"content": "world",
			},
		},
	})
	var writeResult struct {
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(writeRPC.Result, &writeResult); err != nil {
		t.Fatal(err)
	}
	if writeResult.IsError {
		t.Fatalf("write_file returned isError=true: %s", writeRPC.Result)
	}
	diskBytes, err := os.ReadFile(filepath.Join(repo, "hello.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(diskBytes) != "world" {
		t.Fatalf("file content = %q, want world", string(diskBytes))
	}

	// 5. read_file
	readRPC := postMCP(t, mcpURL, k8sHost, map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "read_file",
			"arguments": map[string]any{"path": "repo/hello.txt"},
		},
	})
	var readResult struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(readRPC.Result, &readResult); err != nil {
		t.Fatal(err)
	}
	if len(readResult.Content) == 0 || !strings.Contains(readResult.Content[0].Text, "1: world") {
		t.Fatalf("read_file result = %s, want '1: world'", readRPC.Result)
	}
}
