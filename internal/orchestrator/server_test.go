package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

type mockTaskRunner struct {
	fn func(ctx context.Context, prompt, branchPrefix string, timeoutSeconds *int) (*TaskResult, error)
}

func (m *mockTaskRunner) RunTask(ctx context.Context, prompt, branchPrefix string, timeoutSeconds *int) (*TaskResult, error) {
	return m.fn(ctx, prompt, branchPrefix, timeoutSeconds)
}

func makeServerTestConfig(t *testing.T, createPolicy bool) Config {
	t.Helper()
	policyPath := filepath.Join(t.TempDir(), "default.md")
	if createPolicy {
		if err := os.WriteFile(policyPath, []byte("# Policy\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cfg := defaultTestConfig()
	cfg.PolicyFile = policyPath
	return cfg
}

func TestHealthzAndReadyzOK(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	srv := httptest.NewServer(NewServer(cfg, &mockTaskRunner{}))
	defer srv.Close()

	respHealth, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer respHealth.Body.Close()
	if respHealth.StatusCode != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", respHealth.StatusCode)
	}
	var healthBody map[string]string
	if err := json.NewDecoder(respHealth.Body).Decode(&healthBody); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(healthBody, map[string]string{"status": "ok"}) {
		t.Fatalf("healthBody = %v", healthBody)
	}

	respReady, err := http.Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	defer respReady.Body.Close()
	if respReady.StatusCode != http.StatusOK {
		t.Fatalf("/readyz status = %d, want 200", respReady.StatusCode)
	}
	var readyBody map[string]string
	if err := json.NewDecoder(respReady.Body).Decode(&readyBody); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(readyBody, map[string]string{"status": "ready"}) {
		t.Fatalf("readyBody = %v", readyBody)
	}
}

func TestReadyzReturns503WhenPolicyMissing(t *testing.T) {
	cfg := makeServerTestConfig(t, false)
	srv := httptest.NewServer(NewServer(cfg, &mockTaskRunner{}))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz status = %d, want 503", resp.StatusCode)
	}
}

func TestCreateTaskReturns200OnSucceeded(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	var gotPrompt, gotBranch string
	var gotTimeout *int

	runner := &mockTaskRunner{
		fn: func(_ context.Context, prompt, branchPrefix string, timeoutSeconds *int) (*TaskResult, error) {
			gotPrompt = prompt
			gotBranch = branchPrefix
			gotTimeout = timeoutSeconds
			return &TaskResult{
				TaskID:         "a1b2c3d4",
				HandsSandboxID: "hands-abc",
				BrainJobName:   "agy-brain-a1b2c3d4",
				Phase:          "Succeeded",
				Logs:           "Opened PR #12",
			}, nil
		},
	}

	srv := httptest.NewServer(NewServer(cfg, runner))
	defer srv.Close()

	resp, err := http.Post(
		srv.URL+"/tasks",
		"application/json",
		bytes.NewBufferString(`{"prompt":"Enable TLS on ingress","branch_prefix":"feat/k8s"}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /tasks status = %d, want 200", resp.StatusCode)
	}

	var body TaskResult
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.TaskID != "a1b2c3d4" || body.BrainJobName != "agy-brain-a1b2c3d4" || body.Phase != "Succeeded" {
		t.Fatalf("unexpected response body: %+v", body)
	}
	if gotPrompt != "Enable TLS on ingress" || gotBranch != "feat/k8s" || gotTimeout != nil {
		t.Fatalf("runner args mismatch: prompt=%q branch=%q timeout=%v", gotPrompt, gotBranch, gotTimeout)
	}
}

func TestCreateTaskReturns500OnFailedPhase(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	runner := &mockTaskRunner{
		fn: func(context.Context, string, string, *int) (*TaskResult, error) {
			return &TaskResult{
				TaskID:         "deadbeef",
				HandsSandboxID: "hands-xyz",
				BrainJobName:   "agy-brain-deadbeef",
				Phase:          "Failed",
				Logs:           "agy error",
			}, nil
		},
	}

	srv := httptest.NewServer(NewServer(cfg, runner))
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/tasks", "application/json", bytes.NewBufferString(`{"prompt":"Break something"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("POST /tasks status = %d, want 500", resp.StatusCode)
	}

	var body struct {
		Detail TaskResult `json:"detail"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.Detail.Phase != "Failed" {
		t.Fatalf("expected detail.phase=Failed, got %+v", body)
	}
}

func TestCreateTaskReturns504OnTimeout(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	runner := &mockTaskRunner{
		fn: func(context.Context, string, string, *int) (*TaskResult, error) {
			return nil, fmt.Errorf("%w: agy-brain-1", ErrTaskTimeout)
		},
	}

	srv := httptest.NewServer(NewServer(cfg, runner))
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/tasks", "application/json", bytes.NewBufferString(`{"prompt":"Slow task","timeout_seconds":60}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("POST /tasks status = %d, want 504", resp.StatusCode)
	}

	var body struct {
		Detail string `json:"detail"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(body.Detail, "timed out") {
		t.Fatalf("expected 'timed out' in detail, got %q", body.Detail)
	}
}

func TestCreateTaskValidationErrors(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	srv := httptest.NewServer(NewServer(cfg, &mockTaskRunner{}))
	defer srv.Close()

	badPayloads := []string{
		`{"prompt":"   "}`,
		`{"prompt":"ok","branch_prefix":"../evil"}`,
		`{"prompt":"ok","branch_prefix":"/leading"}`,
		`{"prompt":"ok","branch_prefix":"trailing/"}`,
		`{"prompt":"ok","branch_prefix":"bad//slash"}`,
		`{"prompt":"ok","branch_prefix":""}`,
		`{"prompt":"ok","timeout_seconds":5}`,
		`{"prompt":"ok","timeout_seconds":9000}`,
	}

	for _, payload := range badPayloads {
		resp, err := http.Post(srv.URL+"/tasks", "application/json", bytes.NewBufferString(payload))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnprocessableEntity {
			t.Fatalf("payload %s returned status %d, want 422", payload, resp.StatusCode)
		}
	}
}
