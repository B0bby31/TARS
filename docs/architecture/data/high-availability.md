# High Availability

The orchestrator runs two or more replicas with no sticky sessions. All state the API requires is in PostgreSQL; replicas hold only connections.

**Today:** built, and shown by the [chaos tests](../operations/testing.md#chaos-tests) with two replicas on one PostgreSQL. Not yet run on a cluster.

## What a replica holds

| In memory | Recovered by |
| --- | --- |
| Client SSE connections | Client reconnects with `Last-Event-ID` to any replica. |
| Relay WebSockets | Relay reconnects to any replica and replays. |
| Worker state: what is open, the turn's usage and result, held questions, the ACP link's ids | Stored on the session row in every worker transaction, with the relay `seq` it reflects. The next worker starts from it. |
| Run-timeout timers | The reaper enforces deadlines from the database. |

## Routing between replicas

- **Events go out through the database.** The replica holding a relay appends events; any replica serving a client reads them.
- **Commands come in through the database.** API requests write `session_commands`; the replica holding the relay claims them. It also scans on attach and on a timer, since a wake-up can be missed.
- **Unclaimed relays belong to no session.** A warm sandbox's relay is held by a replica with no session row behind it; that replica binds it when it sees the claim ([hand-off](../components/session-sandbox.md#warm-pools)).
- **Ownership is fenced.** Each attach, and each binding of a warm relay, increments `attach_generation`. A replica with a stale connection fails its next write and drops it, so two replicas never translate for one session.

## Relay

The relay keeps the harness alive across orchestrator restarts and makes delivery lossless.

- It buffers unacknowledged harness output and replays it after reconnecting.
- **A full buffer means backpressure, never drop:** it stops reading the harness.
- **Acknowledge after commit.** The orchestrator stores the last applied relay `seq` in the transaction that writes the events, so a replayed frame is recognised and skipped.
- **Orchestrator → Brain is idempotent.** The handshake and each prompt use fixed JSON-RPC ids (`tars-prompt:<runId>`), and the relay drops a request or an answer whose id it has already forwarded. A new worker repeats what the last one may not have sent.
- **The close code says what next.** `1012`: attach again. `1000` or `1011`: the session is over; stop the harness. Anything else is a lost connection: retry with backoff for 10 minutes, then give up.
- **A lost link has a grace period.** The session row records when its link dropped. If no relay attaches within `TARS_RELAY_GRACE_SECONDS` (60), the reaper fails the session with `AGENT_LOST`.

This covers orchestrator failure. If the `brain` container dies, the buffer and the in-flight turn are lost: the run ends with `RUN_ERROR`. A relay that attaches with no harness for a session that had one fails it at once. The session ends in `error`: only a session waking from hibernation is [rehydrated](../protocols/acp-bridge.md#runs-and-prompt-turns).

## Leader-only work

One replica, chosen by a Kubernetes `Lease`, runs lifecycle reaping, reconciliation and pruning. Everything else is active on every replica, including admission, which uses `FOR UPDATE SKIP LOCKED`. Leader loops re-check state under the session lock, since a `Lease` does not rule out brief overlap.

## Rolling upgrades

- On `SIGTERM` a replica stops accepting relays, then each worker stores its state and closes its relay with `1012` so it attaches elsewhere, then the API stops. Clients reconnect.
- The release keeps `unavailable: 0`, so a replica is always there to take the relays.
- Migrations are additive within a release.
- The relay envelope is versioned separately, since sandboxes started under one orchestrator release keep running under the next.

## Failures

| Failure | Client sees | Lost |
| --- | --- | --- |
| Replica serving the client | SSE drops; reconnect resumes. | Nothing. |
| Replica holding the relay | A short pause. | Nothing. |
| PostgreSQL failover | Requests and streams stall. | Nothing committed. |
| `brain` container or sandbox pod | `RUN_ERROR`. | The in-flight turn. |
| `hands` container | Tool calls fail; it restarts. | Running commands. |
| All replicas down | API unavailable. | Nothing; sandboxes buffer until backpressure, bounded by `shutdownTime`. |
