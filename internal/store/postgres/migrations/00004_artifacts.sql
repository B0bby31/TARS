-- +goose Up
-- Files a session produced. The bytes are in the object store, under
-- sessions/<session_id>/<artifact_id>.
CREATE TABLE artifacts (
    session_id  text NOT NULL REFERENCES sessions ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    artifact_id text NOT NULL,
    run_id      text NOT NULL DEFAULT '',
    name        text NOT NULL,
    mime_type   text NOT NULL,
    size_bytes  bigint NOT NULL,
    sha256      text NOT NULL,
    status      text NOT NULL,
    created_at  timestamptz NOT NULL,
    PRIMARY KEY (session_id, artifact_id)
);
CREATE INDEX artifacts_newest ON artifacts (session_id, created_at DESC, artifact_id DESC) WHERE status = 'ready';

-- +goose Down
DROP TABLE artifacts;
