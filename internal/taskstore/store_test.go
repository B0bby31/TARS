package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"
)

func TestMemoryStoreContract(t *testing.T) {
	s := NewMemoryStore()
	defer s.Close()
	runStoreContractTests(t, s)
}

func TestPostgresStoreContract(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live PostgreSQL contract test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	s, err := NewPostgresStore(ctx, dsn)
	if err != nil {
		t.Fatalf("NewPostgresStore failed: %v", err)
	}
	defer s.Close()

	if _, err := s.pool.Exec(ctx, "TRUNCATE TABLE tasks"); err != nil {
		t.Fatalf("truncate tasks: %v", err)
	}

	runStoreContractTests(t, s)
}

func runStoreContractTests(t *testing.T, s TaskStore) {
	t.Helper()
	ctx := context.Background()

	if err := s.Ping(ctx); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}

	if _, err := s.GetTask(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	parent := &Task{
		TaskID:         "parent01",
		Depth:          0,
		Profile:        "orchestrator",
		Status:         StatusQueued,
		Prompt:         "Coordinate work",
		BranchPrefix:   "feat",
		TimeoutSeconds: 900,
		CreatedAt:      now,
	}
	if err := s.CreateTask(ctx, parent); err != nil {
		t.Fatalf("CreateTask parent: %v", err)
	}

	parentID := parent.TaskID
	child := &Task{
		TaskID:         "child001",
		ParentTaskID:   &parentID,
		Depth:          1,
		Profile:        "k8s-gitops",
		Status:         StatusQueued,
		Prompt:         "Update deployment",
		BranchPrefix:   "feat",
		RepoURL:        "https://github.com/example/repo.git",
		BranchName:     "feat/child001",
		TimeoutSeconds: 600,
		CreatedAt:      now.Add(time.Second),
	}
	if err := s.CreateTask(ctx, child); err != nil {
		t.Fatalf("CreateTask child: %v", err)
	}

	// ListActiveTasks should include both Queued tasks.
	active, err := s.ListActiveTasks(ctx)
	if err != nil {
		t.Fatalf("ListActiveTasks: %v", err)
	}
	if len(active) != 2 {
		t.Fatalf("expected 2 active tasks, got %d", len(active))
	}

	// ListChildTasks should return child001.
	children, err := s.ListChildTasks(ctx, parentID)
	if err != nil {
		t.Fatalf("ListChildTasks: %v", err)
	}
	if len(children) != 1 || children[0].TaskID != "child001" {
		t.Fatalf("unexpected children: %+v", children)
	}

	// Atomic transitions on child001.
	ok, err := s.MarkClaimingHands(ctx, "child001", "agy-hands-child001", "agent-sandboxes", now.Add(2*time.Second))
	if err != nil || !ok {
		t.Fatalf("MarkClaimingHands failed: ok=%v err=%v", ok, err)
	}
	if err := s.SetHandsSandboxID(ctx, "child001", "sandbox-xyz"); err != nil {
		t.Fatalf("SetHandsSandboxID failed: %v", err)
	}
	gotClaiming, err := s.GetTask(ctx, "child001")
	if err != nil {
		t.Fatal(err)
	}
	if gotClaiming.HandsSandboxID != "sandbox-xyz" {
		t.Fatalf("expected HandsSandboxID persisted during ClaimingHands, got %+v", gotClaiming)
	}

	// Repeat transition should return false.
	ok2, err := s.MarkClaimingHands(ctx, "child001", "other", "agent-sandboxes", now)
	if err != nil || ok2 {
		t.Fatalf("expected repeat MarkClaimingHands false, got ok=%v err=%v", ok2, err)
	}

	runningAt := now.Add(5 * time.Second)
	ok, err = s.MarkRunning(ctx, "child001", "sandbox-xyz", "agy-brain-child001", runningAt)
	if err != nil || !ok {
		t.Fatalf("MarkRunning failed: ok=%v err=%v", ok, err)
	}

	got, err := s.GetTask(ctx, "child001")
	if err != nil {
		t.Fatalf("GetTask child001: %v", err)
	}
	if got.Status != StatusRunning || got.HandsSandboxID != "sandbox-xyz" || got.BrainJobName != "agy-brain-child001" {
		t.Fatalf("unexpected running task: %+v", got)
	}
	if got.RunningAt == nil || !got.RunningAt.Equal(runningAt) {
		t.Fatalf("expected RunningAt=%v, got %v", runningAt, got.RunningAt)
	}

	logs := "line 1\nline 2"
	resultJSON := json.RawMessage(`{"approved":true,"pr_number":42}`)
	finishedAt := now.Add(10 * time.Second)
	ok, err = s.MarkTerminal(ctx, "child001", StatusSucceeded, finishedAt, "", resultJSON, &logs)
	if err != nil || !ok {
		t.Fatalf("MarkTerminal failed: ok=%v err=%v", ok, err)
	}

	// Second terminal transition must be a no-op.
	ok, err = s.MarkTerminal(ctx, "child001", StatusCancelled, now.Add(20*time.Second), "cancelled", nil, nil)
	if err != nil || ok {
		t.Fatalf("expected second MarkTerminal false, got ok=%v err=%v", ok, err)
	}

	got, err = s.GetTask(ctx, "child001")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != StatusSucceeded || got.LogsText == nil || *got.LogsText != logs {
		t.Fatalf("unexpected terminal task: %+v", got)
	}
	var parsed map[string]any
	if err := json.Unmarshal(got.ResultJSON, &parsed); err != nil {
		t.Fatalf("unmarshal ResultJSON: %v", err)
	}
	if parsed["approved"] != true {
		t.Fatalf("unexpected ResultJSON: %s", got.ResultJSON)
	}

	// Active tasks should now only include parent01.
	active, err = s.ListActiveTasks(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 1 || active[0].TaskID != "parent01" {
		t.Fatalf("unexpected active tasks after completion: %+v", active)
	}

	// PruneExpiredLogs removes logs older than cutoff.
	pruned, err := s.PruneExpiredLogs(ctx, finishedAt.Add(time.Second))
	if err != nil {
		t.Fatalf("PruneExpiredLogs: %v", err)
	}
	if pruned != 1 {
		t.Fatalf("expected 1 pruned log record, got %d", pruned)
	}
	got, err = s.GetTask(ctx, "child001")
	if err != nil {
		t.Fatal(err)
	}
	if got.LogsText != nil {
		t.Fatalf("expected LogsText pruned to nil, got %q", *got.LogsText)
	}
}
