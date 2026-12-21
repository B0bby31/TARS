package taskstore

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"
)

// MemoryStore is an in-memory thread-safe TaskStore for unit testing.
type MemoryStore struct {
	mu      sync.RWMutex
	pingErr error
	tasks   map[string]*Task
}

// NewMemoryStore constructs an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		tasks: make(map[string]*Task),
	}
}

// SetPingError injects a Ping error for testing readiness checks.
func (m *MemoryStore) SetPingError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pingErr = err
}

// Ping checks injected ping state.
func (m *MemoryStore) Ping(context.Context) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.pingErr
}

// Close is a no-op for MemoryStore.
func (m *MemoryStore) Close() {}

// CreateTask inserts a task copy.
func (m *MemoryStore) CreateTask(_ context.Context, task *Task) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.tasks[task.TaskID]; exists {
		return fmt.Errorf("duplicate task_id %q", task.TaskID)
	}
	cp := cloneTask(task)
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = time.Now().UTC()
	}
	m.tasks[cp.TaskID] = cp
	return nil
}

// GetTask returns a deep copy of a task by ID.
func (m *MemoryStore) GetTask(_ context.Context, taskID string) (*Task, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	t, ok := m.tasks[taskID]
	if !ok {
		return nil, ErrNotFound
	}
	return cloneTask(t), nil
}

// ListActiveTasks returns all non-terminal tasks sorted by CreatedAt ascending.
func (m *MemoryStore) ListActiveTasks(context.Context) ([]*Task, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var out []*Task
	for _, t := range m.tasks {
		if !t.Status.IsTerminal() {
			out = append(out, cloneTask(t))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out, nil
}

// ListChildTasks returns all tasks matching parentTaskID sorted by CreatedAt ascending.
func (m *MemoryStore) ListChildTasks(_ context.Context, parentTaskID string) ([]*Task, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var out []*Task
	for _, t := range m.tasks {
		if t.ParentTaskID != nil && *t.ParentTaskID == parentTaskID {
			cp := cloneTask(t)
			cp.LogsText = nil
			out = append(out, cp)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out, nil
}

// MarkClaimingHands transitions a Queued task to ClaimingHands.
func (m *MemoryStore) MarkClaimingHands(_ context.Context, taskID, claimName, claimNamespace string, startedAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	t, ok := m.tasks[taskID]
	if !ok || t.Status != StatusQueued {
		return false, nil
	}
	t.Status = StatusClaimingHands
	t.HandsClaimName = claimName
	t.HandsNamespace = claimNamespace
	if t.StartedAt == nil {
		ts := startedAt
		t.StartedAt = &ts
	}
	return true, nil
}

// SetHandsSandboxID persists the claimed Hands sandbox ID.
func (m *MemoryStore) SetHandsSandboxID(_ context.Context, taskID, handsSandboxID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if t, ok := m.tasks[taskID]; ok {
		t.HandsSandboxID = handsSandboxID
	}
	return nil
}

// MarkRunning transitions a ClaimingHands task to Running.
func (m *MemoryStore) MarkRunning(_ context.Context, taskID, handsSandboxID, brainJobName string, runningAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	t, ok := m.tasks[taskID]
	if !ok || t.Status != StatusClaimingHands {
		return false, nil
	}
	t.Status = StatusRunning
	t.HandsSandboxID = handsSandboxID
	t.BrainJobName = brainJobName
	if t.RunningAt == nil {
		ts := runningAt
		t.RunningAt = &ts
	}
	return true, nil
}

// MarkTerminal transitions any non-terminal task to a terminal status.
func (m *MemoryStore) MarkTerminal(
	_ context.Context,
	taskID string,
	status TaskStatus,
	finishedAt time.Time,
	errMsg string,
	resultJSON json.RawMessage,
	logsText *string,
) (bool, error) {
	if !status.IsTerminal() {
		return false, fmt.Errorf("status %q is not terminal", status)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	t, ok := m.tasks[taskID]
	if !ok || t.Status.IsTerminal() {
		return false, nil
	}
	t.Status = status
	ts := finishedAt
	t.FinishedAt = &ts
	t.ErrorMessage = errMsg
	if len(resultJSON) > 0 {
		t.ResultJSON = append(json.RawMessage(nil), resultJSON...)
	} else {
		t.ResultJSON = nil
	}
	if logsText != nil {
		cp := *logsText
		t.LogsText = &cp
	}
	return true, nil
}

// PruneExpiredLogs clears logs_text on finished tasks older than olderThan.
func (m *MemoryStore) PruneExpiredLogs(_ context.Context, olderThan time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var count int64
	for _, t := range m.tasks {
		if t.FinishedAt != nil && t.FinishedAt.Before(olderThan) && t.LogsText != nil {
			t.LogsText = nil
			count++
		}
	}
	return count, nil
}

func cloneTask(src *Task) *Task {
	cp := *src
	if src.ParentTaskID != nil {
		v := *src.ParentTaskID
		cp.ParentTaskID = &v
	}
	if src.StartedAt != nil {
		v := *src.StartedAt
		cp.StartedAt = &v
	}
	if src.RunningAt != nil {
		v := *src.RunningAt
		cp.RunningAt = &v
	}
	if src.FinishedAt != nil {
		v := *src.FinishedAt
		cp.FinishedAt = &v
	}
	if len(src.ResultJSON) > 0 {
		cp.ResultJSON = append(json.RawMessage(nil), src.ResultJSON...)
	}
	if len(src.ProfileSpec) > 0 {
		cp.ProfileSpec = append(json.RawMessage(nil), src.ProfileSpec...)
	}
	if len(src.SkillPacks) > 0 {
		cp.SkillPacks = append(json.RawMessage(nil), src.SkillPacks...)
	}
	if src.LogsText != nil {
		v := *src.LogsText
		cp.LogsText = &v
	}
	return &cp
}
