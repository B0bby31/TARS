-- +goose Up
CREATE TABLE IF NOT EXISTS tasks (
    task_id          TEXT PRIMARY KEY,
    parent_task_id   TEXT,
    depth            INTEGER NOT NULL DEFAULT 0,
    profile          TEXT NOT NULL DEFAULT 'default',
    status           TEXT NOT NULL,
    prompt           TEXT NOT NULL,
    branch_prefix    TEXT NOT NULL DEFAULT 'feat',
    repo_url         TEXT NOT NULL DEFAULT '',
    branch_name      TEXT NOT NULL DEFAULT '',
    timeout_seconds  INTEGER NOT NULL,
    hands_claim_name TEXT NOT NULL DEFAULT '',
    hands_namespace  TEXT NOT NULL DEFAULT '',
    hands_sandbox_id TEXT NOT NULL DEFAULT '',
    brain_job_name   TEXT NOT NULL DEFAULT '',
    error_message    TEXT NOT NULL DEFAULT '',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at       TIMESTAMPTZ,
    running_at       TIMESTAMPTZ,
    finished_at      TIMESTAMPTZ,
    result_json      JSONB,
    logs_text        TEXT
);

CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks (status);
CREATE INDEX IF NOT EXISTS idx_tasks_parent_task_id ON tasks (parent_task_id) WHERE parent_task_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_tasks_created_at ON tasks (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_tasks_finished_at ON tasks (finished_at) WHERE finished_at IS NOT NULL;

-- +goose Down
DROP TABLE IF EXISTS tasks;
