package taskstore

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// PostgresStore implements TaskStore backed by PostgreSQL using pgx/v5 and goose migrations.
type PostgresStore struct {
	pool *pgxpool.Pool
}

// NewPostgresStore connects to PostgreSQL, verifies reachability, and applies embedded SQL migrations.
func NewPostgresStore(ctx context.Context, databaseURL string) (*PostgresStore, error) {
	if databaseURL == "" {
		return nil, errors.New("databaseURL must not be empty")
	}

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgresql: %w", err)
	}

	if err := runMigrations(ctx, pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("run migrations: %w", err)
	}

	return &PostgresStore{pool: pool}, nil
}

func runMigrations(ctx context.Context, pool *pgxpool.Pool) error {
	subFS, err := fs.Sub(migrationsFS, "migrations")
	if err != nil {
		return fmt.Errorf("open embedded migrations: %w", err)
	}

	sqlDB := stdlib.OpenDBFromPool(pool)
	defer sqlDB.Close()

	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, subFS)
	if err != nil {
		return fmt.Errorf("create goose provider: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("apply goose migrations: %w", err)
	}
	return nil
}

// Ping verifies database connectivity.
func (s *PostgresStore) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// Close shuts down the underlying connection pool.
func (s *PostgresStore) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

const taskSelectColumns = `
	task_id, parent_task_id, depth, profile, status, prompt, branch_prefix,
	repo_url, branch_name, timeout_seconds, hands_claim_name, hands_namespace,
	hands_sandbox_id, brain_job_name, error_message, created_at, started_at,
	running_at, finished_at, result_json, logs_text, profile_spec, skill_packs
`

const taskSelectColumnsWithoutLogs = `
	task_id, parent_task_id, depth, profile, status, prompt, branch_prefix,
	repo_url, branch_name, timeout_seconds, hands_claim_name, hands_namespace,
	hands_sandbox_id, brain_job_name, error_message, created_at, started_at,
	running_at, finished_at, result_json, NULL::text AS logs_text, profile_spec, skill_packs
`

func scanTask(row pgx.Row) (*Task, error) {
	var t Task
	var status string
	var resultBytes, profileSpecBytes, skillPacksBytes []byte

	err := row.Scan(
		&t.TaskID,
		&t.ParentTaskID,
		&t.Depth,
		&t.Profile,
		&status,
		&t.Prompt,
		&t.BranchPrefix,
		&t.RepoURL,
		&t.BranchName,
		&t.TimeoutSeconds,
		&t.HandsClaimName,
		&t.HandsNamespace,
		&t.HandsSandboxID,
		&t.BrainJobName,
		&t.ErrorMessage,
		&t.CreatedAt,
		&t.StartedAt,
		&t.RunningAt,
		&t.FinishedAt,
		&resultBytes,
		&t.LogsText,
		&profileSpecBytes,
		&skillPacksBytes,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}

	t.Status = TaskStatus(status)
	if len(resultBytes) > 0 {
		t.ResultJSON = json.RawMessage(resultBytes)
	}
	if len(profileSpecBytes) > 0 {
		t.ProfileSpec = json.RawMessage(profileSpecBytes)
	}
	if len(skillPacksBytes) > 0 {
		t.SkillPacks = json.RawMessage(skillPacksBytes)
	}
	return &t, nil
}

// CreateTask inserts a new task record.
func (s *PostgresStore) CreateTask(ctx context.Context, task *Task) error {
	var resultArg, profileSpecArg, skillPacksArg any
	if len(task.ResultJSON) > 0 {
		resultArg = []byte(task.ResultJSON)
	}
	if len(task.ProfileSpec) > 0 {
		profileSpecArg = []byte(task.ProfileSpec)
	}
	if len(task.SkillPacks) > 0 {
		skillPacksArg = []byte(task.SkillPacks)
	}
	createdAt := task.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}

	_, err := s.pool.Exec(ctx, `
		INSERT INTO tasks (
			task_id, parent_task_id, depth, profile, status, prompt, branch_prefix,
			repo_url, branch_name, timeout_seconds, hands_claim_name, hands_namespace,
			hands_sandbox_id, brain_job_name, error_message, created_at, started_at,
			running_at, finished_at, result_json, logs_text, profile_spec, skill_packs
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7,
			$8, $9, $10, $11, $12,
			$13, $14, $15, $16, $17,
			$18, $19, $20, $21, $22, $23
		)
	`,
		task.TaskID,
		task.ParentTaskID,
		task.Depth,
		task.Profile,
		string(task.Status),
		task.Prompt,
		task.BranchPrefix,
		task.RepoURL,
		task.BranchName,
		task.TimeoutSeconds,
		task.HandsClaimName,
		task.HandsNamespace,
		task.HandsSandboxID,
		task.BrainJobName,
		task.ErrorMessage,
		createdAt,
		task.StartedAt,
		task.RunningAt,
		task.FinishedAt,
		resultArg,
		task.LogsText,
		profileSpecArg,
		skillPacksArg,
	)
	return err
}

// GetTask fetches a single task by ID.
func (s *PostgresStore) GetTask(ctx context.Context, taskID string) (*Task, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+taskSelectColumns+` FROM tasks WHERE task_id = $1`, taskID)
	return scanTask(row)
}

// ListActiveTasks returns all tasks in non-terminal statuses ordered by created_at ascending
// without archived logs_text.
func (s *PostgresStore) ListActiveTasks(ctx context.Context) ([]*Task, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+taskSelectColumnsWithoutLogs+`
		FROM tasks
		WHERE status IN ($1, $2, $3)
		ORDER BY created_at ASC
	`, string(StatusQueued), string(StatusClaimingHands), string(StatusRunning))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tasks []*Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, t)
	}
	return tasks, rows.Err()
}

// ListChildTasks returns all tasks whose parent_task_id matches parentTaskID
// without archived logs_text.
func (s *PostgresStore) ListChildTasks(ctx context.Context, parentTaskID string) ([]*Task, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+taskSelectColumnsWithoutLogs+`
		FROM tasks
		WHERE parent_task_id = $1
		ORDER BY created_at ASC
	`, parentTaskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tasks []*Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, t)
	}
	return tasks, rows.Err()
}

// MarkClaimingHands atomically transitions a Queued task to ClaimingHands.
func (s *PostgresStore) MarkClaimingHands(ctx context.Context, taskID, claimName, claimNamespace string, startedAt time.Time) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE tasks
		SET status = $2,
		    hands_claim_name = $3,
		    hands_namespace = $4,
		    started_at = COALESCE(started_at, $5)
		WHERE task_id = $1 AND status = $6
	`, taskID, string(StatusClaimingHands), claimName, claimNamespace, startedAt, string(StatusQueued))
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// SetHandsSandboxID persists the claimed Hands sandbox ID while ClaimingHands.
func (s *PostgresStore) SetHandsSandboxID(ctx context.Context, taskID, handsSandboxID string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE tasks
		SET hands_sandbox_id = $2
		WHERE task_id = $1
	`, taskID, handsSandboxID)
	return err
}

// MarkRunning atomically transitions a ClaimingHands task to Running.
func (s *PostgresStore) MarkRunning(ctx context.Context, taskID, handsSandboxID, brainJobName string, runningAt time.Time) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE tasks
		SET status = $2,
		    hands_sandbox_id = $3,
		    brain_job_name = $4,
		    running_at = COALESCE(running_at, $5)
		WHERE task_id = $1 AND status = $6
	`, taskID, string(StatusRunning), handsSandboxID, brainJobName, runningAt, string(StatusClaimingHands))
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// MarkTerminal atomically transitions any non-terminal task to a terminal status.
func (s *PostgresStore) MarkTerminal(
	ctx context.Context,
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
	var resultArg any
	if len(resultJSON) > 0 {
		resultArg = []byte(resultJSON)
	}

	tag, err := s.pool.Exec(ctx, `
		UPDATE tasks
		SET status = $2,
		    finished_at = $3,
		    error_message = $4,
		    result_json = $5,
		    logs_text = COALESCE($6, logs_text)
		WHERE task_id = $1 AND status IN ($7, $8, $9)
	`,
		taskID,
		string(status),
		finishedAt,
		errMsg,
		resultArg,
		logsText,
		string(StatusQueued),
		string(StatusClaimingHands),
		string(StatusRunning),
	)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// PruneExpiredLogs clears archived logs older than olderThan while preserving task metadata.
func (s *PostgresStore) PruneExpiredLogs(ctx context.Context, olderThan time.Time) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE tasks
		SET logs_text = NULL
		WHERE finished_at IS NOT NULL
		  AND finished_at < $1
		  AND logs_text IS NOT NULL
	`, olderThan)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
