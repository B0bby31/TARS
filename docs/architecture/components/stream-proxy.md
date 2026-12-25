# `tars-stream-proxy`

A secret-free proxy that lets a client watch an agent's screen or terminal without giving the orchestrator a route into a sandbox. Implements the server side of [live-views.md](../../api/live-views.md).

**Today:** built (`cmd/tars-stream-proxy`, `build/stream-proxy.Dockerfile`, `deploy/views/`). Tested in Go against Hands' view server, and as containers against a real `Xvnc` desktop: watched through the proxy, and keys typed through it shown not to arrive while the same keys sent straight to the sandbox did. Not run on a cluster, through the sandbox router, or with noVNC in a browser.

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
    P->>R: WebSocket /views/<kind>, X-Sandbox-ID from the token
    R->>S: Hands' view port (8001)
```

- The orchestrator mints signed viewer tokens (five minutes by default) scoped to one view and sandbox. `streamUrl` is `TARS_STREAM_URL` + `/v1/views/{viewId}` and never points at the orchestrator.
- The proxy holds only public keys. It checks the token before it connects anywhere, answers `live-view-v1` alone, and sends neither the token nor the client's headers upstream. Non-browser clients may use `Authorization: Bearer`.
- Tokens are never written to events or returned by a `GET`.
- The proxy pings each viewer every 30 s and drops one that has answered nothing for 75 s, which frees its place.

## View-only enforcement

| Kind | Enforcement |
| --- | --- |
| `vnc` | Drop client RFB `KeyEvent`, `PointerEvent`, `ClientCutText`, `SetDesktopSize` and QEMU key events; pass the handshake, pixel format, encodings and update requests. Set the shared flag of `ClientInit`, so one viewer never displaces the others. Close on anything that cannot be measured. |
| `terminal_pty` | Forward nothing from the client. |

The sandbox is not trusted to enforce this, so Hands does not try. See [ADR 0015](../decisions/0015-live-views.md).

## Deployment

- Runs in `agent-orchestrator`, with its own `Deployment` and network policy: ingress from the ingress controller; egress to `sandbox-router` and DNS only.
- No Kubernetes API access, no database, no secrets. Stateless.

| Variable | Purpose |
| --- | --- |
| `TARS_VIEWER_PUBLIC_KEYS_FILE` | PEM file of the Ed25519 public keys tokens are checked with. Required. Read again every 30 s, so a key is replaced without a restart; a file that does not parse changes nothing. |
| `TARS_SANDBOX_ROUTER_URL` | The sandbox router, told the sandbox in `X-Sandbox-*` headers. Unset, the sandbox's own DNS name is dialled. |
| `TARS_SANDBOX_NAMESPACE`, `TARS_VIEW_PORT` | Where sandboxes are (`agent-sandboxes`) and the port Hands serves views on (`8001`). |
| `TARS_LISTEN_ADDR`, `TARS_MAX_VIEWERS` | `:8082`; connections served at once (unbounded). |

## Registering views

The orchestrator cannot ask a sandbox what views exist, so a profile declares them (`spec.sandbox.liveViews`). They are active while the session has a sandbox. A `terminal_pty` view carries `metadata` `{cols: 120, rows: 40}`, the fixed size of Hands' terminal; a `vnc` view carries none, since its size is set in the sandbox and not reported. `view.updated` follows every change, and the first run after a view became active carries `ACTIVITY_SNAPSHOT` (`live_view`). A token for a view that has ended is `409 SESSION_CLOSED`.
