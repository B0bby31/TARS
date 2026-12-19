# Live Views Protocol Specification

> **Status:** Draft companion specification (v1)  
> **Parent Contract:** [api-spec.md](./api-spec.md) (§3.8, §4.3, §5.4) · [openapi.yaml](./openapi.yaml)  
> **Supported Kinds:** `vnc`, `terminal_pty`  
> **Mode (v1):** Strictly view-only (`interactive: false`) — no user input or human takeover.

This document defines the supported live-view kinds and their underlying WebSocket wire protocols. In v1, all live views are **strictly view-only** (`interactive: false`): clients may observe the agent's graphical screen or terminal output, with no input injection or human takeover.

---

## 1. Transport & Handshake

All live views stream over **WebSocket (`wss://`)** for the following reasons:

- **Full-duplex binary framing over HTTPS/443:** Even for view-only streams, VNC's RFB protocol requires client-to-server negotiation and update requests (`SetPixelFormat`, `SetEncodings`, `FramebufferUpdateRequest`). WebSocket carries bidirectional binary and text frames over a single TLS connection that traverses corporate firewalls and Kubernetes Ingress without UDP, STUN, or TURN infrastructure.
- **Native fit for standard clients:** `noVNC` and `xterm.js` speak directly over WebSocket without custom framing layers.
- **Stateless zero-privilege proxying:** A lightweight proxy (such as `tars-stream-proxy` in [tars-api-implementation.md](./tars-api-implementation.md#25-liveview--zero-trust-network-isolation)) can verify a short-lived token at upgrade time and forward frames without understanding agent state.
- **Forward compatibility:** Keeps the transport unchanged if interactive mode is added in a future specification revision.

### Connection & Authentication

1. Call `POST /v1/sessions/{sessionId}/views/{viewId}/token` to obtain `{ viewId, streamUrl, token, expiresAt }` (`Cache-Control: no-store`).
2. Connect to `streamUrl` using the subprotocol handshake:
   - **Browser clients:** Offer `Sec-WebSocket-Protocol: live-view-v1, bearer.<token>`.
   - **Server response:** Validate `<token>` and reply with **only** `Sec-WebSocket-Protocol: live-view-v1` in `101 Switching Protocols` (never echoing `bearer.<token>` back, and always selecting a subprotocol offered by the client).
   - **Non-browser clients:** MAY pass `Authorization: Bearer <token>` instead.
3. Tokens **MUST NOT** be placed in URL query strings.

---

## 2. `vnc` (Graphical Desktop & Browser Views)

### Scope

Covers all graphical environments with one protocol and one frontend component (`noVNC`):

- Browser automation sandboxes (e.g., Chromium running under `Xvfb` + minimal window manager + `TigerVNC`).
- Full Linux desktop sandboxes.
- macOS Screen Sharing and Windows VM environments.

### Wire Protocol

- **Standard RFB ([RFC 6143](https://datatracker.ietf.org/doc/html/rfc6143))** carried in **binary WebSocket frames**, matching `noVNC` / `websockify` directly.
- Custom JSON control messages **MUST NOT** be mixed into the VNC WebSocket stream, since `noVNC` expects pure binary RFB bytes.
- Browser clients using `noVNC` connect in view-only mode (e.g., `viewOnly: true`) and pass the auth handshake via `wsProtocols: ["live-view-v1", "bearer.<token>"]`.

### Mandatory View-Only Enforcement (v1)

In v1, all VNC views are strictly view-only (`interactive: false`). The server/proxy **MUST** enforce view-only access — either by connecting upstream in view-only mode or by dropping client-to-server RFB input messages while continuing to allow RFB handshake and framebuffer-update messages (`SetPixelFormat`, `SetEncodings`, `FramebufferUpdateRequest`):

| RFB Message Type | Name | v1 Action |
| --- | --- | --- |
| `4` | `KeyEvent` | Drop |
| `5` | `PointerEvent` | Drop |
| `6` | `ClientCutText` | Drop |

### Optional `LiveView.metadata`

| Field | Type | Description |
| --- | --- | --- |
| `width` | `integer` | Framebuffer width in pixels (e.g., `1280`). |
| `height` | `integer` | Framebuffer height in pixels (e.g., `800`). |

---

## 3. `terminal_pty` (Terminal Views)

### Scope

Streams a read-only view of a pseudo-terminal (PTY) so users can observe shell output live. Compatible directly with `xterm.js` (e.g., configured with `disableStdin: true`).

### Wire Protocol

Uses native WebSocket frame types to separate raw terminal bytes from out-of-band terminal state messages (no base64 encoding or custom byte framing required):

- **Binary frames (Server → Client) — Raw UTF-8 / VT100 PTY output stream:**
  - PTY stdout/stderr, optionally preceded by a buffered scrollback snapshot upon connect.
- **Text frames (Server → Client) — JSON terminal state messages:**
  - Current sandbox PTY dimensions (sent on connect and whenever the PTY resizes):
    ```json
    { "type": "resize", "cols": 120, "rows": 40 }
    ```
  - Process exit notification:
    ```json
    { "type": "exit", "code": 0 }
    ```

### Mandatory View-Only Enforcement (v1)

In v1, all `terminal_pty` views are strictly view-only (`interactive: false`). The server/proxy **MUST** ignore incoming client-to-server binary stdin frames **and** any client-sent `resize` text messages so viewers cannot inject input or resize the active PTY.

### Optional `LiveView.metadata`

| Field | Type | Description |
| --- | --- | --- |
| `cols` | `integer` | Initial terminal column count (e.g., `120`). |
| `rows` | `integer` | Initial terminal row count (e.g., `40`). |
| `shell` | `string` | Shell binary or label (e.g., `"/bin/bash"`). |

---

## 4. Scope & Future Interactivity

In v1, live views are **strictly observe-only** (`interactive: false`): there is no human input, takeover, or handback.

- `LiveView.interactive` is reserved for a future specification revision and **MUST be `false` in v1**.
- If interactive takeover and handback are added in a later revision, coordination will live out-of-band on the **REST + SSE control plane** rather than inside view-specific WebSocket frames (since `vnc` carries pure binary RFB).
