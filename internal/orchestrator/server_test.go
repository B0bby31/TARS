package orchestrator

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	store "github.com/b0bby31/tars/internal/taskstore"
)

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
	cfg.APIToken = "super-secret-tars-token"
	return cfg
}

func newAuthedRequest(method, url string, body io.Reader, token string) *http.Request {
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		panic(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return req
}

func TestHealthzReadyzAndMetrics(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	memStore := store.NewMemoryStore()
	engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(), &mockHandsProvider{})
	engine.Metrics().TasksTotal.WithLabelValues("default", "Queued").Inc()

	srv := httptest.NewServer(NewServer(cfg, engine, memStore, engine.Metrics()))
	defer srv.Close()

	// /healthz unauthenticated
	respHealth, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer respHealth.Body.Close()
	if respHealth.StatusCode != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", respHealth.StatusCode)
	}

	// /readyz unauthenticated -> 200
	respReady, err := http.Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	defer respReady.Body.Close()
	if respReady.StatusCode != http.StatusOK {
		t.Fatalf("/readyz status = %d, want 200", respReady.StatusCode)
	}

	// /readyz returns 503 when DB unreachable
	memStore.SetPingError(errors.New("db down"))
	respDown, err := http.Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	respDown.Body.Close()
	if respDown.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz with db error status = %d, want 503", respDown.StatusCode)
	}
	memStore.SetPingError(nil)

	// /metrics unauthenticated -> exposes tars_tasks_total
	respMetrics, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer respMetrics.Body.Close()
	if respMetrics.StatusCode != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", respMetrics.StatusCode)
	}
	metricsBody, _ := io.ReadAll(respMetrics.Body)
	if !strings.Contains(string(metricsBody), "tars_tasks_total") {
		t.Fatalf("expected tars_tasks_total in /metrics output:\n%s", metricsBody)
	}

	// /readyz returns 503 when policy file missing
	cfgNoPolicy := makeServerTestConfig(t, false)
	srvNoPolicy := httptest.NewServer(NewServer(cfgNoPolicy, engine, memStore, engine.Metrics()))
	defer srvNoPolicy.Close()
	respNoPolicy, err := http.Get(srvNoPolicy.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	respNoPolicy.Body.Close()
	if respNoPolicy.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz missing policy status = %d, want 503", respNoPolicy.StatusCode)
	}
}

func TestBearerAuthEnforcedOnV1Routes(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	memStore := store.NewMemoryStore()
	engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(), &mockHandsProvider{})
	srv := httptest.NewServer(NewServer(cfg, engine, memStore, engine.Metrics()))
	defer srv.Close()

	routes := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/v1/tasks", `{"prompt":"hello"}`},
		{http.MethodGet, "/v1/tasks/abc123", ""},
		{http.MethodGet, "/v1/tasks/abc123/logs", ""},
		{http.MethodPost, "/v1/tasks/abc123/cancel", ""},
	}

	for _, r := range routes {
		for _, badToken := range []string{"", "wrong-token"} {
			var bodyReader io.Reader
			if r.body != "" {
				bodyReader = bytes.NewBufferString(r.body)
			}
			req := newAuthedRequest(r.method, srv.URL+r.path, bodyReader, badToken)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("%s %s with token=%q returned %d, want 401", r.method, r.path, badToken, resp.StatusCode)
			}
		}
	}
}

func TestCreateTaskReturns202AndValidationErrors(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	memStore := store.NewMemoryStore()
	engine := NewEngine(
		cfg,
		memStore,
		fake.NewSimpleClientset(),
		&mockHandsProvider{},
		WithTaskIDGenerator(func() (string, error) { return "a1b2c3d4", nil }),
	)
	srv := httptest.NewServer(NewServer(cfg, engine, memStore, engine.Metrics()))
	defer srv.Close()

	req := newAuthedRequest(
		http.MethodPost,
		srv.URL+"/v1/tasks",
		bytes.NewBufferString(`{"prompt":"Enable TLS on ingress","branch_prefix":"feat/k8s"}`),
		cfg.APIToken,
	)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /v1/tasks status = %d, want 202", resp.StatusCode)
	}

	var task store.Task
	if err := json.NewDecoder(resp.Body).Decode(&task); err != nil {
		t.Fatal(err)
	}
	if task.TaskID != "a1b2c3d4" || task.Status != store.StatusQueued || task.BranchName != "feat/k8s/a1b2c3d4" {
		t.Fatalf("unexpected task response: %+v", task)
	}

	badPayloads := []string{
		`{"prompt":"   "}`,
		`{"prompt":"ok","branch_prefix":"../evil"}`,
		`{"prompt":"ok","branch_prefix":"/leading"}`,
		`{"prompt":"ok","branch_prefix":"trailing/"}`,
		`{"prompt":"ok","branch_prefix":"bad//slash"}`,
		`{"prompt":"ok","branch_prefix":""}`,
		`{"prompt":"ok","timeout_seconds":5}`,
		`{"prompt":"ok","timeout_seconds":9000}`,
		`{"prompt":"ok","profile":"unknown-profile"}`,
		`{"prompt":"ok","repo_url":"https://github.com/example/repo.git"}`,
	}
	for _, payload := range badPayloads {
		badReq := newAuthedRequest(http.MethodPost, srv.URL+"/v1/tasks", bytes.NewBufferString(payload), cfg.APIToken)
		badResp, err := http.DefaultClient.Do(badReq)
		if err != nil {
			t.Fatal(err)
		}
		badResp.Body.Close()
		if badResp.StatusCode != http.StatusUnprocessableEntity {
			t.Fatalf("payload %s returned %d, want 422", payload, badResp.StatusCode)
		}
	}
}

func TestGetTaskAndCancelTask(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	memStore := store.NewMemoryStore()
	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         "task9999",
		Profile:        "default",
		Status:         store.StatusQueued,
		Prompt:         "Check status",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		CreatedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(), &mockHandsProvider{})
	srv := httptest.NewServer(NewServer(cfg, engine, memStore, engine.Metrics()))
	defer srv.Close()

	// Missing task -> 404
	resp404, err := http.DefaultClient.Do(newAuthedRequest(http.MethodGet, srv.URL+"/v1/tasks/missing", nil, cfg.APIToken))
	if err != nil {
		t.Fatal(err)
	}
	resp404.Body.Close()
	if resp404.StatusCode != http.StatusNotFound {
		t.Fatalf("GET missing task = %d, want 404", resp404.StatusCode)
	}

	// Existing task -> 200
	respGet, err := http.DefaultClient.Do(newAuthedRequest(http.MethodGet, srv.URL+"/v1/tasks/task9999", nil, cfg.APIToken))
	if err != nil {
		t.Fatal(err)
	}
	defer respGet.Body.Close()
	if respGet.StatusCode != http.StatusOK {
		t.Fatalf("GET task9999 = %d, want 200", respGet.StatusCode)
	}

	// Cancel task -> 200 Cancelled
	respCancel, err := http.DefaultClient.Do(newAuthedRequest(http.MethodPost, srv.URL+"/v1/tasks/task9999/cancel", nil, cfg.APIToken))
	if err != nil {
		t.Fatal(err)
	}
	defer respCancel.Body.Close()
	if respCancel.StatusCode != http.StatusOK {
		t.Fatalf("POST cancel = %d, want 200", respCancel.StatusCode)
	}
	var cancelled store.Task
	if err := json.NewDecoder(respCancel.Body).Decode(&cancelled); err != nil {
		t.Fatal(err)
	}
	if cancelled.Status != store.StatusCancelled {
		t.Fatalf("expected Cancelled, got %s", cancelled.Status)
	}
}

func TestLogsSnapshotAndLiveSSEStream(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	memStore := store.NewMemoryStore()

	// 1. Archived snapshot task with ?tail=1
	archivedLogs := "first line\nsecond line\n"
	now := time.Now().UTC()
	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         "done0001",
		Profile:        "default",
		Status:         store.StatusSucceeded,
		Prompt:         "Done",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		CreatedAt:      now,
		FinishedAt:     &now,
		LogsText:       &archivedLogs,
	}); err != nil {
		t.Fatal(err)
	}

	// 2. Live Running task for ?follow=true SSE test
	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         "live0001",
		Profile:        "default",
		Status:         store.StatusRunning,
		Prompt:         "Stream logs",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		HandsClaimName: "agy-hands-live0001",
		HandsNamespace: cfg.SandboxNamespace,
		BrainJobName:   "agy-brain-live0001",
		CreatedAt:      now,
		StartedAt:      &now,
	}); err != nil {
		t.Fatal(err)
	}

	pod := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-live0001-pod", "live0001", corev1.PodRunning)
	kube := fake.NewSimpleClientset(pod)
	hands := &mockHandsProvider{}

	pr, pw := io.Pipe()
	engine := NewEngine(
		cfg,
		memStore,
		kube,
		hands,
		WithPodLogStreamer(func(_ context.Context, _, _, container string, _ *int64, _ bool) (io.ReadCloser, error) {
			if container == "agy" {
				return pr, nil
			}
			return nil, errors.New("missing")
		}),
		WithPodLogReader(func(_ context.Context, _, _, _ string) (string, error) {
			return "line one\nline two\n", nil
		}),
	)

	srv := httptest.NewServer(NewServer(cfg, engine, memStore, engine.Metrics()))
	defer srv.Close()

	// Verify snapshot with ?tail=1
	snapResp, err := http.DefaultClient.Do(newAuthedRequest(http.MethodGet, srv.URL+"/v1/tasks/done0001/logs?tail=1", nil, cfg.APIToken))
	if err != nil {
		t.Fatal(err)
	}
	snapBody, _ := io.ReadAll(snapResp.Body)
	snapResp.Body.Close()
	if snapResp.StatusCode != http.StatusOK || string(snapBody) != "second line\n" {
		t.Fatalf("snapshot got status=%d body=%q, want 'second line\\n'", snapResp.StatusCode, string(snapBody))
	}

	// Stream live logs in background and finish task
	go func() {
		_, _ = pw.Write([]byte("line one\n"))
		time.Sleep(30 * time.Millisecond)
		_, _ = pw.Write([]byte("line two\n"))
		_ = pw.Close()
		updatedPod := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-live0001-pod", "live0001", corev1.PodSucceeded)
		_, _ = kube.CoreV1().Pods(cfg.OrchestratorNamespace).UpdateStatus(context.Background(), updatedPod, metav1.UpdateOptions{})
	}()

	sseResp, err := http.DefaultClient.Do(newAuthedRequest(http.MethodGet, srv.URL+"/v1/tasks/live0001/logs?follow=true", nil, cfg.APIToken))
	if err != nil {
		t.Fatal(err)
	}
	defer sseResp.Body.Close()
	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", sseResp.StatusCode)
	}
	if ct := sseResp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("expected text/event-stream Content-Type, got %q", ct)
	}

	var logLines []string
	var sawDone bool
	scanner := bufio.NewScanner(sseResp.Body)
	curEvent := ""
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "event: ") {
			curEvent = strings.TrimPrefix(line, "event: ")
			continue
		}
		if strings.HasPrefix(line, "data: ") {
			data := strings.TrimPrefix(line, "data: ")
			if curEvent == "log" {
				logLines = append(logLines, data)
			} else if curEvent == "done" {
				var donePayload map[string]string
				if err := json.Unmarshal([]byte(data), &donePayload); err != nil {
					t.Fatal(err)
				}
				if donePayload["task_id"] == "live0001" && donePayload["status"] == "Succeeded" {
					sawDone = true
				}
			}
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(logLines, []string{"line one", "line two"}) {
		t.Fatalf("SSE log lines = %v, want [line one line two]", logLines)
	}
	if !sawDone {
		t.Fatal("expected SSE done event with Succeeded status")
	}
}

func TestLogsSSEWaitsThroughPodInitializing(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	memStore := store.NewMemoryStore()
	now := time.Now().UTC()

	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         "initwait1",
		Profile:        "default",
		Status:         store.StatusRunning,
		Prompt:         "Wait for init",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		HandsClaimName: "agy-hands-initwait1",
		HandsNamespace: cfg.SandboxNamespace,
		BrainJobName:   "agy-brain-initwait1",
		CreatedAt:      now,
		StartedAt:      &now,
		RunningAt:      &now,
	}); err != nil {
		t.Fatal(err)
	}

	pod := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-initwait1-pod", "initwait1", corev1.PodPending)
	kube := fake.NewSimpleClientset(pod)
	hands := &mockHandsProvider{}

	pr, pw := io.Pipe()
	var agyAttempts int
	engine := NewEngine(
		cfg,
		memStore,
		kube,
		hands,
		WithPodLogStreamer(func(_ context.Context, _, _, container string, _ *int64, _ bool) (io.ReadCloser, error) {
			if container != "agy" {
				t.Fatalf("unexpected stream request for container %q during live follow", container)
			}
			agyAttempts++
			if agyAttempts < 3 {
				return nil, errors.New("container agy is waiting to start: PodInitializing")
			}
			return pr, nil
		}),
		WithPodLogReader(func(_ context.Context, _, _, _ string) (string, error) {
			return "agy started\n", nil
		}),
	)

	srv := httptest.NewServer(NewServer(cfg, engine, memStore, engine.Metrics()))
	defer srv.Close()

	go func() {
		_, _ = pw.Write([]byte("agy started\n"))
		_ = pw.Close()
		updated := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-initwait1-pod", "initwait1", corev1.PodSucceeded)
		_, _ = kube.CoreV1().Pods(cfg.OrchestratorNamespace).UpdateStatus(context.Background(), updated, metav1.UpdateOptions{})
	}()

	sseResp, err := http.DefaultClient.Do(newAuthedRequest(http.MethodGet, srv.URL+"/v1/tasks/initwait1/logs?follow=true", nil, cfg.APIToken))
	if err != nil {
		t.Fatal(err)
	}
	defer sseResp.Body.Close()

	var logLines []string
	var sawDone bool
	scanner := bufio.NewScanner(sseResp.Body)
	curEvent := ""
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "event: ") {
			curEvent = strings.TrimPrefix(line, "event: ")
			continue
		}
		if strings.HasPrefix(line, "data: ") {
			data := strings.TrimPrefix(line, "data: ")
			if curEvent == "log" {
				logLines = append(logLines, data)
			} else if curEvent == "done" {
				sawDone = true
			}
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if agyAttempts < 3 {
		t.Fatalf("expected retries while PodInitializing, got %d attempt(s)", agyAttempts)
	}
	if !reflect.DeepEqual(logLines, []string{"agy started"}) {
		t.Fatalf("expected agy output after PodInitializing, got %v", logLines)
	}
	if !sawDone {
		t.Fatal("expected SSE done event")
	}
}

func TestSSESanitizesCarriageReturns(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	memStore := store.NewMemoryStore()
	now := time.Now().UTC()
	logs := "step 1\rstep 2\revent: done\r\n"

	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         "crtest1",
		Profile:        "default",
		Status:         store.StatusSucceeded,
		Prompt:         "CR test",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		CreatedAt:      now,
		FinishedAt:     &now,
		LogsText:       &logs,
	}); err != nil {
		t.Fatal(err)
	}

	engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(), &mockHandsProvider{})
	srv := httptest.NewServer(NewServer(cfg, engine, memStore, engine.Metrics()))
	defer srv.Close()

	resp, err := http.DefaultClient.Do(newAuthedRequest(http.MethodGet, srv.URL+"/v1/tasks/crtest1/logs?follow=true", nil, cfg.APIToken))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	body := string(raw)

	if strings.Contains(body, "\r") {
		t.Fatalf("unexpected raw CR in SSE output:\n%q", body)
	}
	if !strings.Contains(body, "data: event: done\n") {
		t.Fatalf("expected CR-separated line prefixed with 'data: ' (not forged event), got:\n%s", body)
	}
}

func TestSSEReconnectsAfterStreamEOFBeforeTaskDone(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	memStore := store.NewMemoryStore()
	now := time.Now().UTC()

	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         "reconn1",
		Profile:        "default",
		Status:         store.StatusRunning,
		Prompt:         "Reconnect SSE",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		HandsClaimName: "agy-hands-reconn1",
		HandsNamespace: cfg.SandboxNamespace,
		BrainJobName:   "agy-brain-reconn1",
		CreatedAt:      now,
		StartedAt:      &now,
		RunningAt:      &now,
	}); err != nil {
		t.Fatal(err)
	}

	pod := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-reconn1-pod", "reconn1", corev1.PodRunning)
	kube := fake.NewSimpleClientset(pod)
	hands := &mockHandsProvider{}

	var streamCalls int
	engine := NewEngine(
		cfg,
		memStore,
		kube,
		hands,
		WithPodLogStreamer(func(_ context.Context, _, _, container string, _ *int64, _ bool) (io.ReadCloser, error) {
			streamCalls++
			if streamCalls == 1 {
				// First stream closes early while pod is still Running.
				return io.NopCloser(strings.NewReader("line 1\nline 2\n")), nil
			}
			// Second stream replays lines 1-2 plus new line 3, then pod finishes.
			updated := makeBrainPod(cfg.OrchestratorNamespace, "agy-brain-reconn1-pod", "reconn1", corev1.PodSucceeded)
			_, _ = kube.CoreV1().Pods(cfg.OrchestratorNamespace).UpdateStatus(context.Background(), updated, metav1.UpdateOptions{})
			return io.NopCloser(strings.NewReader("line 1\nline 2\nline 3\n")), nil
		}),
		WithPodLogReader(func(context.Context, string, string, string) (string, error) {
			return "line 1\nline 2\nline 3\n", nil
		}),
	)

	srv := httptest.NewServer(NewServer(cfg, engine, memStore, engine.Metrics()))
	defer srv.Close()

	resp, err := http.DefaultClient.Do(newAuthedRequest(http.MethodGet, srv.URL+"/v1/tasks/reconn1/logs?follow=true", nil, cfg.APIToken))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	var logLines []string
	var sawDone bool
	scanner := bufio.NewScanner(resp.Body)
	curEvent := ""
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "event: ") {
			curEvent = strings.TrimPrefix(line, "event: ")
			continue
		}
		if strings.HasPrefix(line, "data: ") {
			data := strings.TrimPrefix(line, "data: ")
			if curEvent == "log" {
				logLines = append(logLines, data)
			} else if curEvent == "done" {
				sawDone = true
			}
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if streamCalls < 2 {
		t.Fatalf("expected SSE reconnect (streamCalls >= 2), got %d", streamCalls)
	}
	if !reflect.DeepEqual(logLines, []string{"line 1", "line 2", "line 3"}) {
		t.Fatalf("expected deduplicated lines [line 1 line 2 line 3], got %v", logLines)
	}
	if !sawDone {
		t.Fatal("expected SSE done event")
	}
}

func TestShutdownStreamsClosesOpenSSE(t *testing.T) {
	cfg := makeServerTestConfig(t, true)
	memStore := store.NewMemoryStore()
	now := time.Now().UTC()

	if err := memStore.CreateTask(context.Background(), &store.Task{
		TaskID:         "shut1",
		Profile:        "default",
		Status:         store.StatusQueued,
		Prompt:         "Wait forever",
		BranchPrefix:   "feat",
		TimeoutSeconds: 300,
		CreatedAt:      now,
	}); err != nil {
		t.Fatal(err)
	}

	engine := NewEngine(cfg, memStore, fake.NewSimpleClientset(), &mockHandsProvider{})
	srv := httptest.NewServer(NewServer(cfg, engine, memStore, engine.Metrics()))
	defer srv.Close()

	done := make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(newAuthedRequest(http.MethodGet, srv.URL+"/v1/tasks/shut1/logs?follow=true", nil, cfg.APIToken))
		if err != nil {
			done <- err
			return
		}
		_, err = io.ReadAll(resp.Body)
		resp.Body.Close()
		done <- err
	}()

	time.Sleep(50 * time.Millisecond)
	engine.ShutdownStreams()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected SSE stream to close cleanly on ShutdownStreams, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SSE stream did not close after ShutdownStreams")
	}
}
