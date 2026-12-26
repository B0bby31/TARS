-- +goose Up
-- Live views of a session's sandbox. One per kind; the row outlives the
-- sandbox, its status says whether there is something to watch.
CREATE TABLE views (
    session_id text NOT NULL REFERENCES sessions ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    view_id    text NOT NULL,
    kind       text NOT NULL,
    status     text NOT NULL,
    metadata   jsonb,
    announced  boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (session_id, view_id)
);

-- +goose Down
DROP TABLE views;
