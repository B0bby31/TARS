# Control-Plane MCP (`/mcp`)

A Meta-Orchestrator is an agent that splits work and delegates it. It has no Hands; its tools are the control plane, exposed as an MCP server at `/mcp`. It runs in `agent-sandboxes` like every other sandbox, with one extra network rule for the public port.

**Today:** built in `internal/controlmcp`, tested with scripted agents in process, as local processes and across two replicas. A real harness has not called it, and it has not run on a cluster.

## Tools

| Tool | Replaces | Behaviour |
| --- | --- | --- |
| `list_profiles` | same | Profiles the caller may spawn. |
| `spawn_session` | `spawn_task` | Create a child session and its first run from `profile` and `prompt`. Optional `idleTtlSeconds`, capped by the child profile, and `workspaceId` with `ref`. Returns at once. |
| `get_session` | `get_task` | Child status and latest run, including `Run.result`. |
| `wait_for_runs` | `wait_for_tasks` | Block until the given runs finish or one is `awaiting_interrupt`; the answer covers every run asked for, so each interrupted child is reported. Without `runs`, the latest run of every child. `timeoutSeconds` defaults to 300 and is capped at 1800; `done: false` means time ran out. It fails with `SESSION_CLOSED` when the calling session ends. |
| `get_session_logs` | `get_task_logs` | Recent output of a child: `tailLines` lines, 200 by default; a negative number is `INVALID_INPUT`. |
| `cancel_session` | `cancel_task` | Cancel a child's active run. |
| `close_session` | new | Close a child and release its sandbox. |
| `resolve_interrupt` | new | Answer a child's pending interrupts with `answers`, one per interrupt; this starts a run of the child. Only if the parent's profile allows it. |

Each tool wraps the same engine operation the HTTP API uses. A spawned session differs from any other only in having `parentSessionId` and `depth`; it appears in lists, the tree and the fleet feed, and a user can attach to it. Each child gets its own sandbox and branch.

## Guardrails

Enforced by the orchestrator from the caller's identity and the parent's profile snapshot:

- `depth <= 1`: a child cannot spawn.
- `allowSpawn`, `allowedChildProfiles`, and whether the parent may answer its children's interrupts. A profile outside the list is `FORBIDDEN` whether or not it exists. A profile that spawns cannot be a child.
- `maxChildren` counts children that are neither `closed` nor `error`; closing one frees its place. Unset, it is 5. The parent's row is locked while a child is created, so concurrent spawns on any replicas are counted one at a time.
- A parent sees and acts on only its own children; any other session is `NOT_FOUND` to it.

A failed call is a tool error whose text starts with the API's error code. A failure that is not the caller's is `INTERNAL_ERROR` without the cause, which is logged. A request body is at most 4 MiB.

## Authentication

Calls must be attributable to one parent **session**, since parentage, `maxChildren` and isolation are per session. The orchestrator mints a token each time the session's agent attaches and passes it in ACP `session/new`, as an `Authorization` header on the MCP server entry named `tars` (`TARS_CONTROL_URL` is its address). Nothing is mounted. Only sessions at depth 0 whose profile sets `allowSpawn` get one; it dies with the session, and a session that is over is issued none. Worker sandboxes get no token and cannot reach the public port.

The endpoint is stateless streamable HTTP: every call is authenticated by itself, and any replica answers.

## Interrupts in children

A child needing approval moves to `awaiting_interrupt`; `wait_for_runs` reports it, and it appears in `GET /v1/interrupts`. API clients can always answer. A parent agent can too, with `resolve_interrupt`, when its profile sets `orchestration.resolveChildInterrupts` (off unless set). An answer given by a parent is recorded on the interrupt as `session:<parent id>`.

## When a parent ends

Closing a parent closes its children unless `?cascade=false`. A parent that ends any other way (idle TTL, lifetime, a lost agent) closes them too. The children are closed after the parent's own change has committed; a replica that dies in between leaves them to their own idle TTL and lifetime, and closing the parent again finishes the job. A close that could not close every child fails, so the caller can repeat it, and the replica tries once more behind it. A replica that shuts down waits for the closes it has begun.
