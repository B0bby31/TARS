-- +goose Up
-- Snapshot of resolved SkillPack sources at submit time, so CR edits or
-- deletions cannot alter mounted SkillPacks for in-flight tasks.
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS skill_packs JSONB;

-- +goose Down
ALTER TABLE tasks DROP COLUMN IF EXISTS skill_packs;
