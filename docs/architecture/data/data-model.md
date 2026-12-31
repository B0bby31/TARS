# Data Model

PostgreSQL is the only durable store: resources, the per-session event log, the fleet feed, and the command queue between replicas ([ADR 0005](../decisions/0005-postgres-event-log.md)).

**Today:** `internal/store/postgres` holds this schema as a `goose` series (version table `tars_schema_version`), used when `DATABASE_URL` is set. The task API's `tasks` table is not read or migrated; drop it by hand. `harness_catalog` and `sessions.harness` / `sessions.model` are planned for Phase A of the [harness-decoupling plan](../harness-decoupling-plan.md).

Only columns that carry design weight are listed. The rest mirror [api-spec.md §3](../../api/api-spec.md).

## Tables

| Table | Key | Holds |
| --- | --- | --- |
| `sessions` | `session_id` | `Session`, plus the internal columns below. |
| `runs` | `(session_id, run_id)` | `Run`, plus `request_hash` (idempotent replay versus `RUN_ID_CONFLICT`), `start_seq`, `deadline_at`. |
| `session_events` | `(session_id, seq)` | The append-only AG-UI log: `run_id`, `type`, `payload` as `GET .../events` sends it. |
| `session_messages` | `(session_id, message_id)` | The canonical conversation, ordered by `position`. Serves `GET .../messages`, which reads without locking the session, and prefix validation. |
| `session_commands` | `command_id` | Work for the replica holding a session's relay: `kind` (`prompt`, `resume`, `cancel`), `run_id`, `payload`. Read and deleted under the session lock, so there is no claim state. |
| `interrupts` | `(session_id, interrupt_id)` | `Interrupt`, plus `acp_request_id` and `status`. |
| `fleet_events` | `seq` | The log behind `GET /v1/events`. |
| `fleet_counter` | single row | The fleet's head and pruned-through sequence numbers. |
| `idempotency_keys` | `(principal, path, key)` | Request hash and the session and run it produced, 24-hour expiry. |
| `artifacts` | `(session_id, artifact_id)` | `Artifact`, plus `status`: `pending` until Hands confirms the upload, and listed only when `ready`. Bytes are in the object store under `sessions/<sessionId>/<artifactId>`. |
| `views` | `(session_id, view_id)` | `LiveView`, one per kind, plus whether the event log has shown it since it last became active. |
| `harness_catalog` *(planned)* | `harness` | Discovered harness status (`authenticated`, `unauthenticated`, `expired`, `error`), `default_model`, `models` JSON, `models_refreshed_at`, `error_message`. No secrets: credentials live in Kubernetes Secrets (`agent-orchestrator`). |

Internal columns on `sessions`:

| Column | Purpose |
| --- | --- |
| `profile_snapshot` | The profile as it was at creation. |
| `next_seq` | Counter for this session's events. |
| `pruned_through_seq` | Highest sequence removed by retention. |
| `attach_generation` | Incremented on every relay attach; fences stale connections. |
| `last_applied_relay_seq` | Deduplicates replayed relay frames. |
| `translator_state` | Open message and tool-call ids, buffered updates. |
| `acp_session_id` | The harness's own session id. |
| `harness`, `model` *(planned)* | Selected harness and model for the session (resolved at creation). |
| `idle_since`, `expires_at` | Inputs to the reaper. |

## Rules

- **The session row is the lock** for everything ordered within a session: appending events, changing status, claiming commands.
- **One transaction per state change.** A run's terminal event, the run, the session and the fleet event commit together.
- **Sequence numbers come from counters under lock,** not PostgreSQL sequences ([events and replay](./events-and-replay.md#sequence-numbers)).
- **Derived tables are maintained in the write transaction.** `session_messages` is never rebuilt by replaying the log on the request path.
- **No secrets are stored.** Only hashes of opaque tokens. `RUN_STARTED.input` is stored and visible to all viewers.
- **Notifications are hints.** Every one is paired with rows that polling finds.
- **A session is created under an advisory lock on its id,** since there is no row to lock yet.
- **A transaction that loses a race is run again** (serialization failure, deadlock, two requests taking one idempotency key), so a state change must be safe to repeat.
- **Advisory locks are keyed by schema.** They are database-wide, and two schemas must not share them.

## Retention

| Data | Policy |
| --- | --- |
| `session_events` | Pruned by age for closed sessions; advances `pruned_through_seq`. |
| `fleet_events` | Hours. Only the oldest rows go, a prefix by `seq`, so the feed never has a hole below a kept row. Clients that fall behind re-list. |
| `session_commands` | Deleted when done. |
| `idempotency_keys` | Deleted at expiry, or with the session they point at. |
| Everything else | Kept until a configured age after `closedAt`. |

Any replica may prune; an advisory lock lets one do it at a time, in batches of one short transaction each. Ages are set with `TARS_EVENT_RETENTION_DAYS` (30) and `TARS_SESSION_RETENTION_DAYS` (90); `0` keeps for ever.
