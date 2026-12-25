---
name: postgres-ha-testing
description: >-
  Run TARS PostgreSQL store migrations, commit-ordered replay tests, and
  multi-replica integration tests using the rootless tars-pg-ephemeral helper.
---

# PostgreSQL & HA Testing

Use this workflow when changing `internal/store/`, `internal/store/postgres/`, `internal/engine/`, `internal/stream/`, or `internal/app/replicas_test.go` / `chaos_test.go`.

## Procedure

1. Start the ephemeral rootless PostgreSQL instance (UID 1000, state under `/tmp/pgdata`):
   ```sh
   export TEST_DATABASE_URL="$(tars-pg-ephemeral start)"
   ```
2. Run store and multi-replica tests with `-race`:
   ```sh
   go test -race -count=1 ./internal/store/postgres/...
   go test -race -count=1 ./internal/app -run 'TestReplica|TestChaos'
   ```
3. For migration changes under `internal/store/postgres/migrations/`:
   - Never rewrite an already-committed migration; add the next numbered SQL file.
   - Verify migrations apply cleanly from empty DB and pass `storetest` parity checks against the in-memory store.
   - Confirm `WithSession` lock semantics, commit-ordered sequence numbers, and `CURSOR_EXPIRED` retention invariants remain intact.
4. Clean up when finished:
   ```sh
   tars-pg-ephemeral stop
   ```

## Troubleshooting

- If PostgreSQL fails to start, inspect `/tmp/postgres.log` and confirm `PGHOST=/tmp/pgrun` exists.
- Always use `127.0.0.1:5432` (direct connection) — `LISTEN`/`NOTIFY` does not work through transaction-mode poolers.
