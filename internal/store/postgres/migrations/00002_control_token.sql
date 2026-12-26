-- +goose Up
ALTER TABLE sessions ADD COLUMN control_token_hash text NOT NULL DEFAULT '';

-- +goose Down
ALTER TABLE sessions DROP COLUMN control_token_hash;
