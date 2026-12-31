# 0012: Harness options travel in `session/new`

> **Status:** Superseded by [ADR 0019](./0019-harness-agnostic-profiles-and-runner.md) once the harness-decoupling rebuild lands.

## Context

ACP has no field for what a profile fixes about its harness: which built-in tools are on, which settings files are loaded, the policy. Each harness takes these its own way. Writing them into `$HOME` from a per-profile ConfigMap needs a `seed-home` step that knows every harness, and the orchestrator must know none.

## Decision

`AgentProfile.spec.brain.sessionMeta` is a free-form object. The orchestrator sends it as `_meta` of ACP `session/new`, which the protocol reserves for extensions, and never reads it.

## Consequences

- A profile's restrictions and policy are in one place, written by the operator in the harness's own terms. For Claude that is `claudeCode.options` and `systemPrompt`.
- They come from the profile as it is when the sandbox attaches, not from the session's snapshot.
- A harness that takes no options through `_meta` still needs files in `$HOME`; `seed-home` remains for that and for skills.
- A mistake in `sessionMeta` is the harness's to report: it fails `session/new`, and the session ends in `error`.
