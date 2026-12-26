# 0016: Hibernation is a profile's property, and suspension is ordered by the admission lock

## Context

A session can hibernate only if its sandbox keeps the workspace and the harness's own sessions when the pod goes. That is a property of the pool's template, which the orchestrator cannot see. Waking and suspending are two requests to the runtime for one sandbox, issued by any replica, and the later one wins.

## Decision

- **A profile says it hibernates** with `spec.sandbox.hibernate`, published as `capabilities.custom.hibernation`. `onIdle: "hibernate"` on another profile is `422 INVALID_INPUT`. The backend flag `hibernation` is on when the runtime can suspend.
- **Only `idle` sessions hibernate** ([ADR 0009](./0009-no-hibernation-while-awaiting-interrupt.md)).
- **The transition to `hibernated` and the suspension both happen under the admission lock.** A run may queue the session meanwhile; no replica starts it, and so none asks for the compute back, until the suspension has returned.
- **A suspension that failed is remembered on the session** and asked for again every 30 s by the reaper. A session that wakes first is suspended before it is provisioned, so it starts with a new agent; that this was done is recorded on the session before provisioning, so a replica taking the start over does not repeat it.
- **Waking is `session/load`** with the ACP session id kept from the last agent link. The replay is dropped: updates outside a prompt turn never reach the event log. If the harness refuses the load, a new ACP session gets the stored conversation as text ahead of its first prompt, once.
- **Hands keeps a workspace it finds prepared** for the same repository, and refuses any other non-empty one.

## Consequences

- A hibernated session holds no admission slot and wakes through the queue.
- The seeded fallback loses tool results and whatever the harness kept to itself.
- Suspending holds the admission lock for one request to the runtime. The lock is held on a connection of its own, outside the pool that the work under it uses.
