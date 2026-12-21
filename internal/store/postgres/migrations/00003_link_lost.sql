-- +goose Up
ALTER TABLE sessions ADD COLUMN link_lost_at timestamptz;

-- +goose Down
ALTER TABLE sessions DROP COLUMN link_lost_at;
