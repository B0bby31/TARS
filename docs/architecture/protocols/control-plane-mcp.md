# Control-Plane MCP (`/mcp`)

A Meta-Orchestrator is an agent that splits work and delegates it. It has no Hands; its tools are the control plane, exposed as an MCP server at `/mcp`. It runs in `agent-sandboxes` like every other sandbox, with one extra network rule for the public port.

**Today:** `/mcp` exists with task-based tools and the guardrails below.

## Tools

| Tool | Replaces | Behaviour |
| --- | --- | --- |
| `list_profiles` | same | Profiles the caller may spawn. |
| `spawn_session` | `spawn_task` | Create a child session and its first run. Optional `idleTtlSeconds`, capped by the child profile. |
| `get_session` | `get_task` | Child status and latest run, including `Run.result`. |
| `wait_for_runs` | `wait_for_tasks` | Block until the given runs finish or one is `awaiting_interrupt`. |
| `get_session_logs` | `get_task_logs` | Recent output of a child. |
| `cancel_session` | `cancel_task` | Cancel a child's active run. |
| `close_session` | new | Close a child and release its sandbox. |
| `resolve_interrupt` | new | Answer a child's pending interrupt. Only if the parent's profile allows it. |

Each tool wraps the same engine operation the HTTP API uses. A spawned session differs from any other only in having `parentSessionId` and `depth`; it appears in lists, the tree and the fleet feed, and a user can attach to it. Each child gets its own sandbox and branch.

## Guardrails

Enforced by the orchestrator from the caller's identity and the parent's profile snapshot:

- `depth <= 1`: a child cannot spawn.
- `allowSpawn`, `allowedChildProfiles`, `maxChildren`, and whether the parent may answer its children's interrupts.
- A parent sees and acts on only its own children.

## Authentication

Calls must be attributable to one parent **session**, since parentage, `maxChildren` and isolation are per session. The orchestrator mints a token when the session starts and passes it in ACP `session/new`, as a header on the `/mcp` server entry. Nothing is mounted. Worker sandboxes get no token and cannot reach the public port.

## Interrupts in children

A child needing approval moves to `awaiting_interrupt`; `wait_for_runs` reports it, and it appears in `GET /v1/interrupts`. API clients can always answer. A parent agent can too, with `resolve_interrupt`, when its profile sets `orchestration.resolveChildInterrupts` (**to be added to the CRD**; off unless set). An answer given by a parent is recorded as such on the interrupt.
