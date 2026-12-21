# 0004: The Brain dials out, and its relay does no translation

## Context

The orchestrator needs a bidirectional channel to a harness process inside a sandbox. The orchestrator has no network route into sandboxes, by design.

## Decision

`tars-brain-runner relay` opens a WebSocket **to** the orchestrator and forwards raw ACP between it and the harness's stdio. It adds only an envelope for delivery (`seq`, `ack`). All ACP-to-AG-UI translation is in the orchestrator.

## Consequences

- The control plane still has no route into a sandbox.
- Brain images contain no AG-UI logic, so translation fixes ship with the orchestrator alone.
- The relay must buffer, replay and apply backpressure, since sandboxes outlive orchestrator replicas ([high availability](../data/high-availability.md#relay)).
- The envelope is a versioned internal interface.
