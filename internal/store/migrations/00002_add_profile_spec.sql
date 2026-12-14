-- +goose Up
-- Snapshot of the resolved AgentProfile spec at submit time, so CR edits or
-- deletions cannot change the settings or output schema of in-flight tasks.
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS profile_spec JSONB;

-- +goose Down
ALTER TABLE tasks DROP COLUMN IF EXISTS profile_spec;
