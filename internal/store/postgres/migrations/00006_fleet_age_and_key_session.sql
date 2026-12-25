-- +goose Up

-- now() is when the transaction began, so a slow transaction's fleet events
-- looked older than events with lower sequence numbers. The row is written
-- under the fleet counter's lock: the clock read there rises with seq.
ALTER TABLE fleet_events ALTER COLUMN created_at SET DEFAULT clock_timestamp();
-- Retention removes the feed's oldest rows by seq and no longer looks rows
-- up by age.
DROP INDEX fleet_events_age;

-- Keys are removed with the session they point at.
CREATE INDEX idempotency_keys_session ON idempotency_keys (session_id);

-- +goose Down
DROP INDEX idempotency_keys_session;
CREATE INDEX fleet_events_age ON fleet_events (created_at);
ALTER TABLE fleet_events ALTER COLUMN created_at SET DEFAULT now();
