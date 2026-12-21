# 0001: AG-UI is the client protocol

## Context

Clients need to start runs, stream agent output, reconnect without loss, and answer approval requests, from browsers and from several viewers at once. The alternative considered was relaying ACP to clients over WebSocket.

## Decision

Clients speak REST plus AG-UI 1.0 over SSE. ACP is not exposed.

## Why not ACP to the client

- ACP assumes **one client that owns the agent process** and serves its file and terminal requests. TARS clients are remote, plural, and must not be trusted with that role.
- ACP has **no resumable stream**: no sequence numbers, no replay, no cursor. Those would have to be invented on top.
- It would **expose infrastructure**: working directories, MCP server lists, permission internals.
- It would **tie clients to one harness protocol**, and to WebSocket instead of plain HTTP.

## Consequences

- Stock AG-UI clients work unmodified.
- The orchestrator carries a translation layer ([ACP bridge](../protocols/acp-bridge.md)) and owns everything ACP lacks: durability, ordering, multi-viewer fan-out.
