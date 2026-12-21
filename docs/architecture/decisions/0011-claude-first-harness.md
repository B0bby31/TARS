# 0011: Claude is the first harness

## Context

TARS supports `agy` and Claude. Only one can be built against first. On paper Claude fits the design as written, while `agy` has no documented way to ignore project configuration ([harness verification](../open-questions.md#1-harness-verification)).

## Decision

The first harness is Claude, run as `@agentclientprotocol/claude-agent-acp`. `agy` follows in the second-harness phase.

## Consequences

- The translator's golden files and the hands-on checks are recorded against Claude. What Claude does that ACP leaves open is handled in the translator, not assumed of every harness: it never reports `in_progress`, fills a tool call's input in after announcing it, and names its messages.
- The Brain image has to carry Claude's two binaries. Whether they start in the distroless image is still unverified.
- The fake harness stays the reference for conformance. Nothing in the bridge is specific to Claude except one optional field (the tool name in `_meta`).
