# `tars-orchestrator`

The control plane: a stateless Go service with two or more replicas. It serves the public API, owns every session's state machine, and is the only component that speaks both AG-UI and ACP.

**Today:** serves `/v1/tasks`, `/v1/profiles` and `/mcp` from `internal/orchestrator`. With `TARS_MODE=sessions` the same binary serves the session API of the rebuild instead, as far as the [plan](../implementation-plan.md) has got. It keeps state in PostgreSQL when `DATABASE_URL` is set and in memory otherwise; `TARS_ADMISSION=off` makes a replica serve the API without hosting agents. Agents are fake harnesses inside the process unless `TARS_HARNESS_COMMAND` names an ACP harness; then each session gets a `tars-brain-runner relay` and that harness as local processes, with no isolation, attached through `TARS_INTERNAL_ADDR` (default `127.0.0.1:8081`). See [what is reused](../implementation-plan.md#what-is-reused).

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
| `spec.limits` (**to be added to the CRD**) | `limits` |
| `spec.orchestration` | `orchestration` |

- A request without a profile uses the one named `default`.
- The profile is snapshotted into the session at creation.
- Each profile names a sandbox template and warm pool, which the operator creates ([session sandbox](./session-sandbox.md#warm-pools)). Without them the profile is not runnable.
- Writable profiles should keep `maxIdleTtlSeconds` low, since an idle session holds a sandbox.

**Workspaces.** `GET /v1/workspaces` lists configured repositories, each with a token Secret. Any profile's pool serves any workspace. **Today** there is one repository per deployment.

**`Session.runtime`** exposes Kubernetes names for operators:

```json
{ "sandboxNamespace": "agent-sandboxes", "sandboxClaimName": "tars-sess-01jq8x7k2v9m4b6p", "sandboxName": "sandbox-abc123" }
```

A client may supply any `threadId`. It is stored as given; Kubernetes names are derived from a sanitised prefix plus a hash.

## Session engine

State machines are defined in [api-spec.md §3.4–3.5](../../api/api-spec.md). What causes each transition:

| Transition | Cause |
| --- | --- |
| → `queued` | `POST /v1/sessions` with a new `threadId`. |
| `queued` → `starting` | Admission: a replica counts the sessions holding a sandbox and claims the oldest queued one, under one advisory lock so the cap holds across replicas, and creates a `SandboxClaim`. |
| `starting` → `running` | The claimed sandbox's relay is attached; workspace prepared; ACP handshake; first prompt sent. |
| `running` → `idle` / `closed` | The prompt turn ends. With `idleTtlSeconds: 0` the session closes. |
| `running` → `awaiting_interrupt` | A permission request arrives. |
| `awaiting_interrupt` / `idle` → `running` | A new or resuming run is accepted. |
| `idle` → `hibernated` / `closed` | The reaper applies `onIdle`. Hibernating suspends the sandbox. |
| `hibernated` → `queued` → `starting` → `running` | A new run arrives. Waking goes through admission like a new session, so hibernation cannot be used to exceed the concurrency caps. |
| any → `closed` | `POST .../close`, or lifetime exceeded. |
| `starting` → `error` | Provisioning fails or the relay never attaches. |

**Clocks.** `runTimeoutSeconds` is enforced by the replica holding the relay, with the reaper as backstop. `idleTtlSeconds` and `maxLifetimeSeconds` are enforced by the reaper from database timestamps. The sandbox's `shutdownTime` is a last resort if the orchestrator is down.

**Admission.** Concurrency caps apply to sessions holding a sandbox. Sessions over the cap stay `queued`. A run cancelled while its session is `queued` does not close the session: it keeps its place and becomes `idle` once it has a sandbox. A run accepted for a session that has a sandbox but that no replica starts (cancel grace + stop timeout, plus a margin) fails with `AGENT_LOST` and the session goes to `error`.

**Reconciliation.** The leader compares sessions with sandbox claims and repairs both directions.

## Logs

`GET .../logs` reads the sandbox pod's container logs through the Kubernetes API, `brain` and `hands` interleaved with a container prefix. No route into the sandbox is needed.

- Logs exist only while the pod does: nothing after close, hibernation or eviction. The event log is the durable record.
- Anything a container writes to stdout or stderr is visible to every API client. The runner and Hands must never log credentials, and the harness's stderr is passed through a redaction filter in the runner.
