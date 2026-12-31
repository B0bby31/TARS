# `tars-orchestrator`

The control plane: a stateless Go service with two or more replicas. It serves the public API, owns every session's state machine, and is the only component that speaks both AG-UI and ACP.

**Today:** `cmd/tars-orchestrator` serves the session API and `/mcp` as far as the [plan](../implementation-plan.md) has got. It keeps state in PostgreSQL when `DATABASE_URL` is set and in memory otherwise; `TARS_ADMISSION=off` makes a replica serve the API without hosting agents. Agents are fake harnesses inside the process by default. `TARS_HARNESS_COMMAND` runs each session as a `tars-brain-runner relay` and that harness as local processes, with no isolation. `TARS_RUNTIME=kubernetes` runs each session in a [session sandbox](./session-sandbox.md) (`internal/runtime/kube`); the manifests in `deploy/` do that and **have not been run on a cluster**. Relays attach through `TARS_INTERNAL_ADDR`, which also serves `/healthz` and `/readyz`: a replica is ready while it is not shutting down, its profiles and warm pools are listed and its store answers.

**Target ([ADR 0019](../decisions/0019-harness-agnostic-profiles-and-runner.md), [ADR 0020](../decisions/0020-harness-broker-auth-and-models.md)):** `tars-orchestrator` also serves `/v1/harnesses*` backed by [`tars-harness-broker`](./harness-broker.md) (`TARS_HARNESS_BROKER_URL`), stores per-harness credentials in `agent-orchestrator` Secrets (`tars-harness-cred-<harness>`), caches discovered models in PostgreSQL (`harness_catalog`), validates optional `harness`/`model` on `POST /v1/sessions`, and serves `/internal/harness-credential` and `/internal/session-bundle` on `:8081`.

## Structure

```mermaid
flowchart TB
    API["Public :8080: /v1/*, /mcp"] --> Engine["Session engine"]
    Attach["Internal :8081: relay attach"] --> Bridge["ACP client + translator"]
    Engine --> Store[("PostgreSQL")]
    Bridge --> Store
    Store --> Streams["Event streams"] --> API
    Engine --> Runtime["Sandbox runtime"]
    Profiles["Profile informer"] --> Engine
    Leader["Leader loops: reaper, reconciler, pruner"] --> Engine
```

- The **engine never talks to a sandbox.** It writes a command row; the replica holding that sandbox's relay acts on it.
- The **bridge never talks to a client.** It appends events; streams read them out.
- Relay attachment has its **own port**, so the rule admitting sandboxes exposes nothing else.

| Area | Detail |
| --- | --- |
| API, validation, idempotency, errors | [api-spec.md §2, §4](../../api/api-spec.md) |
| ACP client and translation | [ACP bridge](../protocols/acp-bridge.md) |
| Event log and streams | [Events and replay](../data/events-and-replay.md) |
| Sandbox runtime | [Session sandbox](./session-sandbox.md) |
| `/mcp` | [Control-plane MCP](../protocols/control-plane-mcp.md) |
| Credentials it issues or checks | [Credentials](../security/credentials.md) |

## Mapping API resources

**Capabilities.** Flags are turned on phase by phase ([plan](../implementation-plan.md#capability-flags)); an unbuilt feature answers `501 CAPABILITY_UNSUPPORTED`. `version` is the orchestrator's build version, unrelated to the API version ([ADR 0006](../decisions/0006-api-versioning.md)).

**Profiles.** Each `AgentProfile` CRD becomes one `Profile`:

| CRD | `Profile` field |
| --- | --- |
| Validation, missing skill pack or template | `runnable`, `problems`, `warnings` |
| Sandbox and harness capabilities | AG-UI `AgentCapabilities` |
| `spec.limits`; what is left out takes a default | `limits` |
| `spec.orchestration` | `orchestration` |

- A request without a profile uses the one named `default`.
- The profile is snapshotted into the session at creation.
- Each profile names its warm pool in `spec.sandbox.warmPool`; the operator creates the pool and its template ([session sandbox](./session-sandbox.md#warm-pools)). Without the pool the profile is not runnable.
- **Today:** `spec.brain.sessionMeta` is passed to the harness untouched ([ADR 0012](../decisions/0012-harness-options-in-session-meta.md)). **Target ([ADR 0019](../decisions/0019-harness-agnostic-profiles-and-runner.md)):** `AgentProfile` drops `spec.brain` in favour of harness-agnostic `policy`, `policyFrom`, `skills`, `capabilities`, and optional `defaults` / `allowedHarnesses`; per-harness ACP translation lives in the orchestrator.
- Writable profiles should keep `maxIdleTtlSeconds` low, since an idle session holds a sandbox.

**Workspaces.** `GET /v1/workspaces` lists the repositories of the file `TARS_WORKSPACES_FILE` names (a ConfigMap): id, name, `https` location, default ref and, for a private repository, the Secret holding its token. The file may name a default workspace for sessions that ask for none. Any profile's pool serves any workspace; a profile without Hands takes none. The session's branch is its `branchPrefix` (default `tars/`) plus a name derived from the session id.

**`Session.runtime`** exposes Kubernetes names for operators:

```json
{ "sandboxNamespace": "agent-sandboxes", "sandboxClaimName": "tars-sess-01jq8x7k2v9m-4b6pc0ffee12", "sandboxName": "sandbox-abc123", "sandboxPod": "sandbox-abc123" }
```

A client may supply any `threadId`. It is stored as given; Kubernetes names are derived from a sanitised prefix plus a hash.

## Session engine

State machines are defined in [api-spec.md §3.4–3.5](../../api/api-spec.md). What causes each transition:

| Transition | Cause |
| --- | --- |
| → `queued` | `POST /v1/sessions` with a new `threadId`. |
| `queued` → `starting` | Admission: a replica counts the sessions holding a sandbox and claims the oldest queued one, under one advisory lock, held on a connection outside the pool, so the cap holds across replicas, and creates a `SandboxClaim`. It puts a start claim on the session and renews it while the session is `starting`. |
| `starting` → `running` | The claimed sandbox's relay is attached; workspace prepared; ACP handshake; first prompt sent. |
| `running` → `idle` / `closed` | The prompt turn ends. With `idleTtlSeconds: 0` the session closes. |
| `running` → `awaiting_interrupt` | A permission request arrives. |
| `awaiting_interrupt` / `idle` → `running` | A new or resuming run is accepted. |
| `idle` → `hibernated` / `closed` | The reaper applies `onIdle`. Hibernating suspends the sandbox, under the admission lock so that a wake cannot overtake it ([ADR 0016](../decisions/0016-hibernation.md)). Since the lock stops all admission, a suspension gets 30 s (`SuspendRetry`) and is then asked for again; one is attempted per session at a time. |
| `hibernated` → `queued` → `starting` → `running` | A new run arrives. Waking goes through admission like a new session, so hibernation cannot be used to exceed the concurrency caps. If the run is cancelled before the session is admitted, the session is `hibernated` again. |
| any → `closed` | `POST .../close`, or lifetime exceeded. |
| `starting` → `error` | Provisioning fails or the relay never attaches. A replica that is stopping fails nothing it was still provisioning: it gives its start claim up, and another replica's admission pass provisions again at once. After a crash that happens once the claim has gone 15 s (`StartLease`) without renewal. The startup timeout (5 min) still bounds the whole start. |

**Clocks.** `runTimeoutSeconds` is enforced by the replica holding the relay, with the reaper as backstop. `idleTtlSeconds` and `maxLifetimeSeconds` are enforced by the reaper from database timestamps. The sandbox's `shutdownTime` is a last resort if the orchestrator is down.

**Admission.** Concurrency caps apply to sessions holding a sandbox. Sessions over the cap stay `queued`. With `TARS_MAX_QUEUED_SESSIONS` set, a new session or the wake of a hibernated one that would exceed it is refused with `429 CONCURRENCY_LIMIT`; the queue is counted under the admission lock, so concurrent requests are counted one at a time. A run cancelled while its session is `queued` does not close the session: it keeps its place and becomes `idle` once it has a sandbox. A run accepted for a session that has a sandbox but that no replica starts (cancel grace + stop timeout, plus a margin) fails with `AGENT_LOST` and the session goes to `error`.

**Reconciliation.** Claims whose session is closed, failed or unknown are deleted, a minute after their creation at the earliest. A session that lost its sandbox is noticed through its relay. **Today** every replica does this; it moves to the leader with [leader election](../data/high-availability.md).

## Logs

`GET .../logs` reads the sandbox pod's container logs through the Kubernetes API: `brain`, then `hands`, each line prefixed with its container. With `tail` it is the pod's last lines, whichever container wrote them, in the order written. Following (`follow=true` or `Accept: text/event-stream`) streams every container's lines as SSE `log` events; a line longer than about 64 KiB is sent in pieces, characters kept whole, and one container's log failing ends the stream, so the client can follow again. No route into the sandbox is needed.

- Logs exist only while the pod does: nothing after close, hibernation or eviction. The event log is the durable record.
- Anything a container writes to stdout or stderr is visible to every API client. The runner and Hands must never log credentials. A redaction filter for the harness's stderr in the runner is **not built yet**.
