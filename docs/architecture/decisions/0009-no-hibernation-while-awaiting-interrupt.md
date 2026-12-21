# 0009: A session awaiting an interrupt is not hibernated

## Context

A pending ACP permission request lives only in the harness's memory. `session/load` does not restore it.

## Decision

The sandbox stays up while a session is `awaiting_interrupt`. The idle clock does not run; only `maxLifetimeSeconds` and the interrupt's own expiry end the wait.

## Consequences

- An approval, when it arrives, answers exactly the request that was asked.
- An unanswered interrupt holds a sandbox for up to `maxLifetimeSeconds`. Clusters and warm pools are sized for that.
- If the Brain is lost anyway, the request is gone. The orchestrator cancels the interrupt (`interrupt.resolved`, `cancelled`) and leaves the session ready for a new run; the user asks again.
