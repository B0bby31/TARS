# 0002: ACP is the harness protocol

## Context

**Today** the Brain runs one headless turn and the orchestrator reads its logs. Multi-turn sessions, cancellation and approvals need a live, structured channel to the harness, and it should not be specific to one vendor.

## Decision

The orchestrator is an ACP client. Every harness runs in ACP mode, natively or through an adapter. The headless `stream-json` path is removed; a one-shot worker is a session that closes after its first run.

## Consequences

- One integration covers `agy` and Claude, the two supported harnesses, and leaves room for others. Both implement ACP on paper ([open question](../open-questions.md#1-harness-verification)).
- ACP's permission requests give interrupts a natural source.
- The orchestrator advertises no `fs` or `terminal` capabilities, so ACP never becomes a path from the harness into the control plane.
- AG-UI sends full history per run and ACP wants only new content; the orchestrator bridges the two.
