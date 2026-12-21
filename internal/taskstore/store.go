package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// TaskStatus represents the lifecycle state of an orchestrated task.
type TaskStatus string

const (
	StatusQueued        TaskStatus = "Queued"
	StatusClaimingHands TaskStatus = "ClaimingHands"
	StatusRunning       TaskStatus = "Running"
	StatusSucceeded     TaskStatus = "Succeeded"
	StatusFailed        TaskStatus = "Failed"
	StatusCancelled     TaskStatus = "Cancelled"
	StatusTimedOut      TaskStatus = "TimedOut"
)

// IsTerminal reports whether s is a terminal task status.
func (s TaskStatus) IsTerminal() bool {
	switch s {
	case StatusSucceeded, StatusFailed, StatusCancelled, StatusTimedOut:
		return true
	default:
		return false
	}
}

// ErrNotFound is returned when a requested task does not exist in the store.
var ErrNotFound = errors.New("task not found")

// Task represents a persisted TARS task record.
type Task struct {
	TaskID         string          `json:"task_id"`
	ParentTaskID   *string         `json:"parent_task_id,omitempty"`
	Depth          int             `json:"depth"`
	Profile        string          `json:"profile"`
	Status         TaskStatus      `json:"status"`
	Prompt         string          `json:"prompt"`
	BranchPrefix   string          `json:"branch_prefix"`
	RepoURL        string          `json:"repo_url,omitempty"`
	BranchName     string          `json:"branch_name,omitempty"`
	TimeoutSeconds int             `json:"timeout_seconds"`
	HandsClaimName string          `json:"hands_claim_name,omitempty"`
	HandsNamespace string          `json:"hands_namespace,omitempty"`
	HandsSandboxID string          `json:"hands_sandbox_id,omitempty"`
	BrainJobName   string          `json:"brain_job_name,omitempty"`
	ErrorMessage   string          `json:"error_message,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	StartedAt      *time.Time      `json:"started_at,omitempty"`
	RunningAt      *time.Time      `json:"running_at,omitempty"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`
	ResultJSON     json.RawMessage `json:"result_json,omitempty"`
	LogsText       *string         `json:"-"`
	// ProfileSpec is the AgentProfile spec resolved at submit time. It is nil for
	// tasks created before profiles were snapshotted.
	ProfileSpec json.RawMessage `json:"-"`
	// SkillPacks is the sorted snapshot of SkillPack sources resolved at submit
	// time. It is nil when the task uses no SkillPacks or pre-dates Milestone 3.
	SkillPacks json.RawMessage `json:"-"`
}

// TaskStore defines durable persistence operations for TARS tasks.
type TaskStore interface {
	Ping(ctx context.Context) error
	CreateTask(ctx context.Context, task *Task) error
	GetTask(ctx context.Context, taskID string) (*Task, error)
	// ListActiveTasks and ListChildTasks omit archived LogsText; use GetTask to retrieve logs.
	ListActiveTasks(ctx context.Context) ([]*Task, error)
	ListChildTasks(ctx context.Context, parentTaskID string) ([]*Task, error)
	MarkClaimingHands(ctx context.Context, taskID, claimName, claimNamespace string, startedAt time.Time) (bool, error)
	SetHandsSandboxID(ctx context.Context, taskID, handsSandboxID string) error
	MarkRunning(ctx context.Context, taskID, handsSandboxID, brainJobName string, runningAt time.Time) (bool, error)
	MarkTerminal(ctx context.Context, taskID string, status TaskStatus, finishedAt time.Time, errMsg string, resultJSON json.RawMessage, logsText *string) (bool, error)
	PruneExpiredLogs(ctx context.Context, olderThan time.Time) (int64, error)
	Close()
}
