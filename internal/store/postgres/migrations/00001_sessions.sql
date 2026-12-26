-- +goose Up

-- A session row is also the lock for everything ordered within the session.
CREATE TABLE sessions (
    session_id              text PRIMARY KEY,
    parent_session_id       text NOT NULL DEFAULT '',
    depth                   integer NOT NULL DEFAULT 0,
    profile                 text NOT NULL,
    status                  text NOT NULL,
    workspace               jsonb,
    lifecycle               jsonb NOT NULL,
    active_run_id           text NOT NULL DEFAULT '',
    latest_run_id           text NOT NULL DEFAULT '',
    pending_interrupt_count integer NOT NULL DEFAULT 0,
    usage                   jsonb,
    created_by              text NOT NULL DEFAULT '',
    created_at              timestamptz NOT NULL,
    started_at              timestamptz,
    last_activity_at        timestamptz,
    expires_at              timestamptz,
    closed_at               timestamptz,
    error_message           text NOT NULL DEFAULT '',
    runtime                 jsonb,
    profile_snapshot        json,
    next_seq                bigint NOT NULL DEFAULT 1,
    pruned_through_seq      bigint NOT NULL DEFAULT 0,
    attach_generation       bigint NOT NULL DEFAULT 0,
    last_applied_relay_seq  bigint NOT NULL DEFAULT 0,
    translator_state        json,
    acp_session_id          text NOT NULL DEFAULT '',
    last_completed_run_id   text NOT NULL DEFAULT '',
    last_terminal_seq       bigint NOT NULL DEFAULT 0,
    idle_since              timestamptz,
    queued_at               timestamptz,
    starting_at             timestamptz,
    next_deadline_at        timestamptz,
    run_ordinal             bigint NOT NULL DEFAULT 0
);
CREATE INDEX sessions_newest ON sessions (created_at DESC, session_id DESC);
CREATE INDEX sessions_status ON sessions (status);
CREATE INDEX sessions_queue ON sessions (COALESCE(queued_at, created_at), session_id) WHERE status = 'queued';
CREATE INDEX sessions_deadline ON sessions (next_deadline_at) WHERE next_deadline_at IS NOT NULL;
CREATE INDEX sessions_parent ON sessions (parent_session_id) WHERE parent_session_id <> '';
CREATE INDEX sessions_closed ON sessions (closed_at) WHERE closed_at IS NOT NULL;

CREATE TABLE runs (
    session_id          text NOT NULL REFERENCES sessions ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    run_id              text NOT NULL,
    ordinal             bigint NOT NULL,
    parent_run_id       text NOT NULL DEFAULT '',
    status              text NOT NULL,
    start_seq           bigint NOT NULL DEFAULT 0,
    outcome             jsonb,
    result              json,
    usage               jsonb,
    error               jsonb,
    created_at          timestamptz NOT NULL,
    started_at          timestamptz,
    finished_at         timestamptz,
    request_hash        text NOT NULL DEFAULT '',
    input               json,
    deadline_at         timestamptz,
    cancel_requested_at timestamptz,
    PRIMARY KEY (session_id, run_id)
);
CREATE INDEX runs_order ON runs (session_id, ordinal);

-- The append-only AG-UI log. payload is stored as it is sent.
CREATE TABLE session_events (
    session_id text NOT NULL REFERENCES sessions ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    seq        bigint NOT NULL,
    run_id     text NOT NULL,
    type       text NOT NULL,
    payload    json NOT NULL,
    PRIMARY KEY (session_id, seq)
);

-- The canonical conversation, maintained in the transaction that writes the
-- events it derives from. role, tool_call_id and call_ids repeat what is in
-- message so that ordering decisions need not read it.
CREATE TABLE session_messages (
    session_id   text NOT NULL REFERENCES sessions ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    message_id   text NOT NULL,
    position     bigint NOT NULL,
    seq          bigint NOT NULL,
    run_id       text NOT NULL DEFAULT '',
    role         text NOT NULL,
    tool_call_id text NOT NULL DEFAULT '',
    call_ids     text[] NOT NULL DEFAULT '{}',
    message      json NOT NULL,
    PRIMARY KEY (session_id, message_id)
);
CREATE INDEX session_messages_order ON session_messages (session_id, position);

-- Work for the replica that holds a session's agent link.
CREATE TABLE session_commands (
    command_id text PRIMARY KEY,
    session_id text NOT NULL REFERENCES sessions ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    kind       text NOT NULL,
    run_id     text NOT NULL DEFAULT '',
    payload    json,
    created_at timestamptz NOT NULL
);
CREATE INDEX session_commands_session ON session_commands (session_id, created_at, command_id);

CREATE TABLE interrupts (
    session_id       text NOT NULL REFERENCES sessions ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    interrupt_id     text NOT NULL,
    run_id           text NOT NULL,
    interrupt        jsonb NOT NULL,
    agent_request_id text NOT NULL DEFAULT '',
    options          json,
    status           text NOT NULL,
    created_at       timestamptz NOT NULL,
    expires_at       timestamptz,
    resolved_at      timestamptz,
    resolved_by_run  text NOT NULL DEFAULT '',
    resolved_by      text NOT NULL DEFAULT '',
    PRIMARY KEY (session_id, interrupt_id)
);
CREATE INDEX interrupts_pending ON interrupts (created_at DESC, interrupt_id DESC) WHERE status = 'pending';

-- The log behind GET /v1/events. payload is the whole data object.
CREATE TABLE fleet_events (
    seq        bigint PRIMARY KEY,
    type       text NOT NULL,
    session_id text NOT NULL,
    payload    json NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX fleet_events_age ON fleet_events (created_at);

-- One row. Fleet sequence numbers come from it under its row lock, so they
-- are allocated in commit order.
CREATE TABLE fleet_counter (
    only_row           boolean PRIMARY KEY DEFAULT true CHECK (only_row),
    head_seq           bigint NOT NULL DEFAULT 0,
    pruned_through_seq bigint NOT NULL DEFAULT 0
);
INSERT INTO fleet_counter DEFAULT VALUES;

CREATE TABLE idempotency_keys (
    principal    text NOT NULL,
    path         text NOT NULL,
    key          text NOT NULL,
    request_hash text NOT NULL,
    session_id   text NOT NULL,
    run_id       text NOT NULL,
    expires_at   timestamptz NOT NULL,
    PRIMARY KEY (principal, path, key)
);
CREATE INDEX idempotency_keys_expiry ON idempotency_keys (expires_at);

-- +goose Down
DROP TABLE idempotency_keys, fleet_counter, fleet_events, interrupts, session_commands, session_messages, session_events, runs, sessions;
