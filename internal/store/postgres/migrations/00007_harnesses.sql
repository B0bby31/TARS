-- +goose Up

ALTER TABLE sessions
    ADD COLUMN harness text NOT NULL DEFAULT '',
    ADD COLUMN model   text NOT NULL DEFAULT '';

CREATE TABLE harness_catalog (
    harness             text PRIMARY KEY,
    display_name        text NOT NULL DEFAULT '',
    status              text NOT NULL DEFAULT 'unauthenticated',
    auth_methods        jsonb NOT NULL DEFAULT '[]'::jsonb,
    default_model       text NOT NULL DEFAULT '',
    models              jsonb NOT NULL DEFAULT '[]'::jsonb,
    models_refreshed_at timestamptz,
    error_message       text NOT NULL DEFAULT '',
    updated_at          timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- +goose Down
DROP TABLE harness_catalog;
ALTER TABLE sessions
    DROP COLUMN model,
    DROP COLUMN harness;
