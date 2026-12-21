# `tars-stream-proxy`

A secret-free proxy that lets a client watch an agent's screen or terminal without giving the orchestrator a route into a sandbox. Implements the server side of [live-views.md](../../api/live-views.md).

**Today:** does not exist, and Hands has no VNC server or PTY stream.

## Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant O as tars-orchestrator
    participant P as tars-stream-proxy
    participant R as sandbox-router
    participant S as Session sandbox

    C->>O: POST .../views/{viewId}/token
    O-->>C: streamUrl, token, expiresAt
    C->>P: WebSocket, Sec-WebSocket-Protocol: live-view-v1, bearer.<token>
    P->>P: verify signature, expiry, viewId
    P-->>C: 101, live-view-v1
    P->>R: upstream (sandbox from token)
    R->>S: VNC or PTY port
```

- The orchestrator mints short-lived signed viewer tokens scoped to one view and sandbox. `streamUrl` never points at the orchestrator.
- The proxy holds only the public key. It checks the token at upgrade time and never echoes it back.
- Tokens are never written to events or returned by a `GET`.

## View-only enforcement

| Kind | Enforcement |
| --- | --- |
| `vnc` | Drop client RFB `KeyEvent`, `PointerEvent`, `ClientCutText`; pass handshake and update requests. |
| `terminal_pty` | Discard client binary frames and `resize` messages. |

## Deployment

- Runs in `agent-orchestrator`, with its own `Deployment` and network policy: ingress from the ingress controller; egress to `sandbox-router` and DNS only.
- No Kubernetes API access, no database, no secrets. Stateless.

## Registering views

The orchestrator cannot ask a sandbox what views exist. A view is registered when the orchestrator sees the tool call that starts one in the ACP stream, or when a template declares a standing view. It then emits `ACTIVITY_SNAPSHOT` (`live_view`) and `view.updated`. The exact rule is settled in the live views phase.
