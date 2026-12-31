# Agent Orchestration API Specification (v1)

> **Status:** v1 specification  
> **Audience:** Frontend / client developers and backend implementers  
> **Wire Protocols:** HTTP REST + Server-Sent Events (SSE) + [AG-UI 1.0](https://docs.ag-ui.com/spec/1.0/index.md)

---

## 1. Overview

This specification defines a unified, backend-agnostic HTTP and SSE contract for orchestrating autonomous and interactive AI agents. The interaction with AI agents is done via the AG-UI 1.0 specification.

Key design properties:

- **Sessions:** The lifecycle of every agent is managed by a **Session** that executes one or more sequential **Runs** in response to user or parent-agent input.
- **Direct AG-UI 1.0 Compatibility:** `POST /v1/sessions` implements the standard AG-UI 1.0 HTTP-SSE binding (`RunAgentInput` → `text/event-stream`) directly, so any unmodified AG-UI 1.0 client can point straight at `/v1/sessions` using backend defaults, while full-featured clients pass `profile`, `workspace`, and `lifecycle` options in `forwardedProps` and use the `/v1/*` management endpoints.
- **AG-UI 1.0 Conformance:** To each session, there is an associated `events` endpoint that is conformant to the AG-UI 1.0 specification.
- **Fleet:** In addition, there is the notion of **fleet** modelling all the concurrent **Sessions**. It has an `events` endpoint following our own spec. 
- **Reconnect & Multi-Viewer Safety:** Session and fleet SSE streams stamp every event with a monotonic integer `seq` (`id: <seq>`) and honor `Last-Event-ID`, allowing clients to close, refresh, sleep, or open multiple tabs without losing events.
- **Capability-Gated Extensions:** Optional features such as live media views (view-only VNC graphical/browser views and terminal streams) and downloadable artifacts are advertised via `GET /v1/capabilities` so frontends can enable UI panels dynamically without backend-specific branching.

### Client-Facing Interaction Model

```mermaid
flowchart LR
    Client["Client Application"]

    subgraph Backend["Backend API (/v1)"]
        REST["Control Plane REST"]
        FleetSSE["Fleet SSE (/v1/events)"]
        SessionSSE["Session AG-UI 1.0 SSE"]
        Media["Views & Artifacts"]
    end

    Client -->|"Commands & Queries"| REST
    FleetSSE -->|"Fleet Updates"| Client
    SessionSSE -->|"Agent Event Stream"| Client
    Client <-->|"Live Views & Files"| Media
```

> **Note on media & file URLs:** From the client's perspective, there is only one API entry point. `POST /views/{viewId}/token` mints a short-lived `streamUrl` + `token`, and `/artifacts/{artifactId}` returns a `presignedUrl` (or `302` redirect) so a backend can optionally serve heavy binary streams or downloads from the same server *or* offload them to dedicated media/storage endpoints without changing client code.

---

## 2. Conventions & Stability Rules

### 2.1 Base URL, Encoding & Timestamps

- All API routes are rooted under **`/v1`**.
- Request and response payloads use `application/json; charset=utf-8`, except SSE streams (`text/event-stream; charset=utf-8`), raw logs (`text/plain; charset=utf-8`), and binary artifact downloads.
- Control-plane / fleet REST timestamps use **RFC 3339 UTC** strings (e.g., `"2026-12-17T00:15:00Z"`).
- Embedded AG-UI 1.0 event `timestamp` fields follow AG-UI 1.0 (`integer` Unix epoch milliseconds within the JSON safe-integer range).

### 2.2 Field & Enum Casing

To stay consistent across the entire REST + SSE surface and match AG-UI 1.0 directly:

- **JSON property names, path parameters, and query parameters** across the entire API — both fleet/control-plane objects and embedded AG-UI 1.0 objects — use **`camelCase`** (e.g., `sessionId`, `runId`, `idleTtlSeconds`, `nextCursor`, `threadId`, `inputTokens`).
- **Enum string values** use lowercase `snake_case` (e.g., `"awaiting_interrupt"`, `"timed_out"`, `"git_remote"`, `"terminal_pty"`, alongside AG-UI 1.0's `"resolved"`, `"cancelled"`, `"interrupt"`).
- **Fleet SSE event names** (`GET /v1/events`) use lowercase dot-separated `<resource>.<action>` strings (e.g., `"session.updated"`, `"interrupt.created"`).
- **Error codes and AG-UI event `type` discriminators** use `SCREAMING_SNAKE_CASE` (e.g., `"PROFILE_NOT_RUNNABLE"`, `"TOOL_CALL_START"`).

### 2.3 Authentication, Identity & Browser Transports

- All `/v1/*` requests require `Authorization: Bearer <token>`.
- Resources include an optional `createdBy` string field identifying the authenticated principal when multi-user authentication is used.
- **Browser SSE clients:** Because native browser `EventSource` cannot send custom `Authorization` headers, web clients MUST consume all SSE endpoints (`GET /v1/events`, `GET /v1/sessions/{sessionId}/events`, `GET /v1/sessions/{sessionId}/logs?follow=true`) via **`fetch()`-based streaming** (e.g., `@ag-ui/client` or `@microsoft/fetch-event-source`), passing `Authorization: Bearer <token>` and `Last-Event-ID`.
- **Browser WebSocket & Artifact downloads:**
  - Live-view WebSocket connections pass their short-lived token using the **`Sec-WebSocket-Protocol`** header (`["live-view-v1", "bearer.<token>"]`) rather than URL query parameters.
  - Artifact downloads support `fetch()` with `Authorization: Bearer <token>` as well as `Accept: application/json` (`?redirect=false`) on `GET /v1/sessions/{sessionId}/artifacts/{artifactId}` to obtain a short-lived `presignedUrl` suitable for `<a href>` / `<img>` elements.

### 2.4 Idempotency (`Idempotency-Key`)

- Clients SHOULD send an `Idempotency-Key: <uuid>` header on **`POST /v1/sessions`**.
- **Scope & retention:** Keys are scoped per authenticated principal (or globally in single-token deployments) and endpoint path, and retained for at least **24 hours**.
- **Replay behavior:**
  - Replaying the same `Idempotency-Key` with an identical request body — including while the original session or run is still `queued` or `running` — returns the original resource (`202` `{ session, run }`) without creating a duplicate.
  - Reusing a key with a different request payload (including a different `runId`) returns `409 Conflict` (`IDEMPOTENCY_CONFLICT`).
  - See [§4.2 `POST /sessions`](#post-v1sessions) for replay behavior when `Accept: text/event-stream` is requested.
- **Client-supplied `runId` uniqueness:** `runId` MUST be unique within a session. Re-submitting `POST /v1/sessions` with the same `threadId` + `runId` and an identical request body is treated as an idempotent replay (even without an `Idempotency-Key` header), returning the existing `202` response or attaching to its stream under `Accept: text/event-stream`; reusing an existing `runId` with a different request body returns `409 RUN_ID_CONFLICT`.

### 2.5 Pagination Envelope, Default Ordering & Watermarks

Every list endpoint returns a JSON object envelope — **never a bare JSON array** — so filters, metadata, and pagination remain additive:

```json
{
  "items": [],
  "nextCursor": "eyJjcmVhdGVkQXQiOiIyMDI2LTEyLTE3VDAwOjAwOjAwWiJ9"
}
```

- Query parameters: `?limit=50&cursor=<opaque>` (default `limit` is `50`; server may clamp to a documented maximum such as `200`).
- `nextCursor` is omitted when there are no further pages.
- **Default sort ordering:**
  - `GET /v1/sessions`, `GET /v1/interrupts`, `GET /v1/sessions/{sessionId}/artifacts`: newest first (`createdAt DESC`, tie-broken by ID).
  - `GET /v1/sessions/{sessionId}/runs`: chronological (`createdAt ASC`).
  - `GET /v1/profiles`, `GET /v1/workspaces`: lexicographical (`name ASC`).
- **Fleet watermark (`fleetSeq`):** `GET /v1/sessions` and `GET /v1/interrupts` include a top-level `fleetSeq` integer representing the current fleet event sequence watermark at snapshot time, allowing clients to open `GET /v1/events?afterSeq=<fleetSeq>` without missing updates between list and subscribe. When paginating across multiple pages, clients MUST capture `fleetSeq` from the **first page** and subscribe using that value (overlapping updates are idempotent, whereas using a later page's `fleetSeq` could miss updates to items returned on page 1).

### 2.6 Error Envelope

All non-2xx JSON responses (prior to opening an SSE stream) return:

```json
{
  "error": {
    "code": "PROFILE_NOT_RUNNABLE",
    "message": "Profile 'e2e-browser' is missing a required dependency.",
    "details": {
      "profile": "e2e-browser",
      "problems": ["missing required runtime"]
    }
  }
}
```

Canonical error codes:

| HTTP Status | `error.code` | Meaning |
| --- | --- | --- |
| `400` / `422` | `INVALID_INPUT` | Malformed JSON, invalid `RunAgentInput`, invalid `threadId` format, invalid lifecycle bounds, changed session options on an existing session, or a `resume` that leaves an interrupt uncovered. |
| `401` | `UNAUTHENTICATED` | Missing or invalid Bearer token. |
| `403` | `FORBIDDEN` | Caller lacks permission for the target session (including a `threadId` that belongs to another principal's session), profile, or child spawn rule. |
| `404` | `NOT_FOUND` | Session, run, profile, workspace, interrupt, view, or artifact not found. |
| `409` | `SESSION_CLOSED` | Attempted to start a run, cancel, or attach a view on a session that is `closed` or in `error`. |
| `409` | `RUN_ALREADY_ACTIVE` | Attempted `POST /v1/sessions` while another run in the session is `queued` or `running`. |
| `409` | `RUN_NOT_ACTIVE` | Attempted `POST /cancel` when no run is active (e.g., `idle` or `awaiting_interrupt`) or the specified `runId` is not active. |
| `409` | `RUN_ID_CONFLICT` | Client-supplied `runId` already exists in this session with a different request body. |
| `409` | `HISTORY_MISMATCH` | `RunAgentInput.messages` does not match the session's persisted message prefix. |
| `409` | `IDEMPOTENCY_CONFLICT` | `Idempotency-Key` reused with a different request payload. |
| `410` | `INTERRUPT_EXPIRED` | Resumed with `status: "resolved"` against an interrupt whose `expiresAt` has passed (must use `"cancelled"`). |
| `410` | `CURSOR_EXPIRED` | `Last-Event-ID` or `afterSeq` is older than the earliest retained sequence (`afterSeq > 0 && afterSeq < prunedThroughSeq`; `details` includes `prunedThroughSeq`). |
| `422` | `PROFILE_NOT_RUNNABLE` | Profile exists but cannot currently be scheduled or run. |
| `422` | `HARNESS_NOT_AUTHENTICATED` | Requested harness is supported by this backend but has no active login. |
| `429` | `CONCURRENCY_LIMIT` | Hard admission limit exceeded (e.g., max queue depth, max active sessions per principal, or parent `maxChildren`); normal slot contention queues with `status: "queued"`. |
| `501` | `CAPABILITY_UNSUPPORTED` | Requested endpoint or lifecycle option is disabled in `GET /v1/capabilities`. |
| `500` | `INTERNAL_ERROR` | Unexpected backend error. |

### 2.7 Forward Compatibility

- Clients MUST ignore unrecognized fields on JSON objects, unknown flags in `GET /v1/capabilities`, unknown AG-UI `CUSTOM` event names, and unknown fleet event types on `GET /v1/events`.
- Backends MUST preserve arbitrary values in `RunAgentInput.forwardedProps` and follow AG-UI 1.0's asymmetric unknown-property tolerance rules.

---

## 3. Core Resource Schemas

### 3.1 `CapabilitiesResponse` (`GET /v1/capabilities`)

Allows a client to discover what a backend supports at connection time without hardcoding backend names.

```json
{
  "apiVersion": "1",
  "backend": "remote-sandbox",
  "version": "1.0.0",
  "eventProtocol": "ag-ui/1.0",
  "capabilities": {
    "sessions": true,
    "sessionTrees": true,
    "hibernation": true,
    "interrupts": true,
    "workspaces": true,
    "artifacts": true,
    "harnesses": true,
    "historyEditing": false,
    "liveViews": ["vnc", "terminal_pty"]
  }
}
```

- `backend`: Opaque backend identifier string (for example, `"remote-sandbox"` or `"local-daemon"`). Frontends SHOULD gate behavior on `capabilities` flags rather than branching on `backend`.
- **Baseline AG-UI HTTP-SSE:** Direct AG-UI 1.0 HTTP-SSE streaming (`Accept: text/event-stream` on `POST /v1/sessions`) is required on all conformant v1 backends.
- **Reserved capability:** `historyEditing` is reserved for a future specification revision and **MUST be `false` in v1**.
- **Uniform capability enforcement:** Whenever a capability flag is `false` (or `liveViews` is empty), invoking the corresponding endpoint or lifecycle option MUST return **`501 CAPABILITY_UNSUPPORTED`** (for example: `GET /v1/workspaces` when `workspaces: false`, `lifecycle.onIdle: "hibernate"` when `hibernation: false`, `/views` when `liveViews` is `[]`, `/artifacts` when `artifacts: false`, or `/v1/harnesses*` when `harnesses: false`).

### 3.2 `Profile` (`GET /v1/profiles`)

Describes an available agent configuration, embedding standard AG-UI 1.0 `AgentCapabilities` alongside lifecycle limits and orchestration metadata.

```json
{
  "name": "e2e-browser",
  "description": "Run end-to-end browser verification with a live VNC view.",
  "runnable": true,
  "problems": [],
  "warnings": [],
  "capabilities": {
    "identity": {
      "name": "e2e-browser",
      "type": "coding-agent",
      "description": "Isolated browser verification agent"
    },
    "transport": {
      "streaming": true
    },
    "tools": {
      "supported": true,
      "clientProvided": false
    },
    "output": {
      "structuredOutput": true
    },
    "state": {
      "snapshots": true,
      "deltas": true
    },
    "multiAgent": {
      "supported": false
    },
    "reasoning": {
      "supported": true
    },
    "execution": {
      "codeExecution": true,
      "sandboxed": true,
      "maxExecutionTime": 3600000
    },
    "humanInTheLoop": {
      "supported": true,
      "approvals": true,
      "interrupts": true
    },
    "custom": {
      "liveViews": ["vnc"],
      "artifacts": true
    }
  },
  "outputSchema": {
    "type": "object",
    "required": ["passed", "summary"],
    "properties": {
      "passed": { "type": "boolean" },
      "summary": { "type": "string" }
    }
  },
  "limits": {
    "defaultRunTimeoutSeconds": 900,
    "maxRunTimeoutSeconds": 3600,
    "defaultIdleTtlSeconds": 300,
    "maxIdleTtlSeconds": 1800,
    "maxLifetimeSeconds": 14400
  },
  "orchestration": {
    "allowSpawn": false,
    "allowedChildProfiles": [],
    "maxChildren": 0
  },
  "allowedHarnesses": [],
  "defaults": {
    "harness": "claude",
    "model": "claude-sonnet-4-6"
  },
  "metadata": {
    "readOnly": false
  }
}
```

Profiles are harness-agnostic: `capabilities.identity.type` describes the agent's role (e.g., `"coding-agent"`), never a harness name. `allowedHarnesses` optionally restricts which harnesses may run the profile (omitted or empty permits any authenticated harness), and `defaults` optionally names the harness and model used when session creation omits them.

### 3.3 `Workspace` (`GET /v1/workspaces`)

Represents a repository or project directory registered with the backend.

```json
{
  "workspaceId": "ws_checkout_app",
  "name": "acme/checkout-app",
  "kind": "git_remote",
  "location": "https://github.com/acme/checkout-app.git",
  "defaultRef": "main",
  "metadata": {}
}
```

- `kind`: `"git_remote"` or `"local_path"`.
- `location`: Remote repository URL (for `"git_remote"`) or absolute local path (for `"local_path"`).

### 3.4 `Session` (`GET /v1/sessions/{sessionId}`)

A `Session` is an AG-UI 1.0 thread: its `sessionId` **is** the AG-UI `threadId` (the same string, named `sessionId` on this API's own resources and `threadId` inside AG-UI objects). It hosts one or more sequential `Run`s. Also returned in `GET /v1/sessions` (list) and in the `202` response of `POST /v1/sessions`.

```json
{
  "sessionId": "sess_01JQ8X7K2V9M4B6P",
  "parentSessionId": "sess_01JQ8X61A0000001",
  "depth": 1,
  "profile": "e2e-browser",
  "harness": "claude",
  "model": "claude-sonnet-4-6",
  "status": "running",
  "workspace": {
    "workspaceId": "ws_checkout_app",
    "location": "https://github.com/acme/checkout-app.git",
    "ref": "main",
    "branchPrefix": "feat",
    "branchName": "feat/sess_01JQ8X7K2V9M4B6P"
  },
  "lifecycle": {
    "runTimeoutSeconds": 900,
    "idleTtlSeconds": 300,
    "maxLifetimeSeconds": 14400,
    "onIdle": "close"
  },
  "activeRunId": "run_01JQ8X7M99Z11111",
  "latestRunId": "run_01JQ8X7M99Z11111",
  "pendingInterruptCount": 0,
  "usage": [
    {
      "provider": "google",
      "model": "gemini-2.5-pro",
      "inputTokens": 42100,
      "outputTokens": 3850,
      "totalTokens": 45950,
      "cachedInputTokens": 28000,
      "reasoningTokens": 1200
    }
  ],
  "createdBy": "alex",
  "createdAt": "2026-12-17T00:10:00Z",
  "startedAt": "2026-12-17T00:10:04Z",
  "lastActivityAt": "2026-12-17T00:12:30Z",
  "expiresAt": "2026-12-17T04:10:00Z",
  "closedAt": null,
  "errorMessage": null,
  "runtime": {
    "backendId": "worker-98f21a"
  }
}
```

- `workspace`: Optional. Omitted for profiles that do not operate on a codebase (e.g., orchestrators or standalone research/browser agents).
- `harness`: Required. The resolved harness running the session, fixed for its lifetime.
- `model`: Nullable (`string | null`). The resolved model ID selected at creation (fixed for the session's lifetime), or `null` when the harness does not expose model selection.
- `runtime`: Optional opaque map for backend-specific diagnostic identifiers (never required by the client).

#### Lifecycle Clocks (`lifecycle`)

Three explicit clocks govern session longevity without ambiguity:

1. **`runTimeoutSeconds`**: Maximum wall-clock duration of a single active `Run`. Exceeding it transitions the active `Run` to `timed_out` and emits `RUN_ERROR` (`code: "RUN_TIMEOUT"`).
2. **`idleTtlSeconds`**: How long the session remains warm in `status: "idle"` *after* a run finishes before applying `onIdle`. **This clock counts only time spent in `idle` — it does NOT run while `queued`, `starting`, `running`, or `awaiting_interrupt`**:
   - **`0`**: Ephemeral one-shot behavior — the session closes and releases its execution resources immediately once a run finishes in a non-interrupt terminal state (`succeeded`, `cancelled`, `failed`, or `timed_out`). If a run pauses with `outcome.type == "interrupt"`, the session transitions to `awaiting_interrupt` and stays alive until all interrupts are answered/abandoned or until `maxLifetimeSeconds` is reached. Passing an interrupt's `expiresAt` does **not** automatically close or auto-abandon the session — it only prevents resuming with `status: "resolved"` (`410 INTERRUPT_EXPIRED`), requiring the client to submit `status: "cancelled"`.
   - **`> 0`**: Keeps the session warm in `idle` after completion so a user can inspect views or submit follow-up runs.
   - **`onIdle`**: `"close"` (terminates the session) or `"hibernate"` (releases active compute while preserving conversation state so the next run on the session transparently resumes it). Backends with `hibernation: true` MAY also hibernate compute while in `awaiting_interrupt` (preserving logical `status: "awaiting_interrupt"` and respecting `expiresAt`), waking transparently when the resuming run arrives.
3. **`maxLifetimeSeconds`**: Hard upper bound from `createdAt` (capped by the profile's `limits.maxLifetimeSeconds`), enforced regardless of whether the session is `idle`, `running`, or `awaiting_interrupt` (including interrupts without `expiresAt`). When `maxLifetimeSeconds` is reached, the backend force-closes the session and reaps its resources:
   - If a run is **`running`**: emits `RUN_ERROR` with `code: "SESSION_EXPIRED"` (`Run.status` becomes `"failed"`) and `run.updated` on `GET /v1/events`.
   - If a run is **`queued`**: emits `RUN_ERROR` with `code: "SESSION_EXPIRED"` as that run's first and only AG-UI event (`Run.status` becomes `"failed"`), so a client waiting on the `POST` SSE response receives a terminal event instead of a silent disconnect.
   - If any interrupts are pending (`awaiting_interrupt`): emits `interrupt.resolved` with `status: "cancelled"` on `GET /v1/events` for each pending interrupt so dashboard inbox badges clear.
   - Transitions the session to `status: "closed"` (`closedAt` set) and emits `session.updated` on `GET /v1/events`.

#### Session `status` State Machine

| `status` | Meaning |
| --- | --- |
| `queued` | Waiting for scheduling capacity. |
| `starting` | Provisioning execution environment and agent process. |
| `idle` | Warm and ready for the next run (`activeRunId` is `null`). |
| `running` | Actively executing `activeRunId`. |
| `awaiting_interrupt` | Latest run ended with AG-UI `outcome.type == "interrupt"`; waiting for a resuming run. |
| `hibernated` | Execution compute released; conversation state persisted and resumed by the next run. |
| `closed` | Permanently terminated (`closedAt` set). |
| `error` | Unrecoverable startup or backend failure (`errorMessage` set). Terminal: no further runs are accepted; the session can only be closed. |

### 3.5 `Run` (`GET /v1/sessions/{sessionId}/runs/{runId}`)

Represents a single execution turn inside a `Session` (maps 1-to-1 to AG-UI 1.0 `runId`). Also returned in `GET /v1/sessions/{sessionId}/runs` (list) and in the `202` responses of `POST /v1/sessions` and `POST /v1/sessions/{sessionId}/cancel`:

```json
{
  "runId": "run_01JQ8X7M99Z11111",
  "sessionId": "sess_01JQ8X7K2V9M4B6P",
  "parentRunId": null,
  "startSeq": 1,
  "status": "succeeded",
  "outcome": {
    "type": "success"
  },
  "result": {
    "passed": true,
    "summary": "Checkout flow verified on staging."
  },
  "usage": [
    {
      "provider": "google",
      "model": "gemini-2.5-pro",
      "inputTokens": 42100,
      "outputTokens": 3850,
      "totalTokens": 45950,
      "cachedInputTokens": 28000,
      "reasoningTokens": 1200
    }
  ],
  "error": null,
  "createdAt": "2026-12-17T00:10:00Z",
  "startedAt": "2026-12-17T00:10:04Z",
  "finishedAt": "2026-12-17T00:12:41Z"
}
```

- `startSeq`: Integer sequence number of this run's first AG-UI event — its `RUN_STARTED`, or an initial `RUN_ERROR` for a run that failed before starting (`null` while `queued`). Clients wishing to replay an active run from its `RUN_STARTED` can subscribe with `afterSeq = startSeq - 1`.
- `status`: `"queued" | "running" | "succeeded" | "interrupted" | "cancelled" | "failed" | "timed_out"`.
- `outcome`: Exact AG-UI 1.0 `RunFinishedOutcome` union (`{ "type": "success", "pendingToolCallIds"?: [...] }`, `{ "type": "interrupt", "interrupts": [...] }`, or `{ "type": "cancelled" }`), present when the run ended via `RUN_FINISHED`.
- `error`: `null`, or `{ "code": "<string>", "message": "<string>" }` when the run ended via `RUN_ERROR`.
- `result`: Optional structured JSON result (validated against the profile's `outputSchema` when defined).

| Terminal AG-UI Event | `Run.status` |
| --- | --- |
| `RUN_FINISHED` (`outcome` absent or `type: "success"`) | `succeeded` |
| `RUN_FINISHED` (`outcome.type: "interrupt"`) | `interrupted` |
| `RUN_FINISHED` (`outcome.type: "cancelled"`) | `cancelled` |
| `RUN_ERROR` (`code: "RUN_TIMEOUT"`) | `timed_out` |
| `RUN_ERROR` (any other error) | `failed` |

### 3.6 `SessionTreeNode` (`GET /v1/sessions/{sessionId}/tree`)

```json
{
  "session": {
    "sessionId": "sess_01JQ8X61A0000001",
    "depth": 0,
    "profile": "orchestrator",
    "status": "running"
  },
  "children": [
    {
      "session": {
        "sessionId": "sess_01JQ8X7K2V9M4B6P",
        "parentSessionId": "sess_01JQ8X61A0000001",
        "depth": 1,
        "profile": "e2e-browser",
        "status": "running"
      },
      "children": []
    }
  ]
}
```

*(Tree nodes return full `Session` objects; abridged above for brevity.)*

### 3.7 `PendingInterrupt` (`GET /v1/interrupts`)

Wraps the exact AG-UI 1.0 `Interrupt` object with its session and run identifiers:

```json
{
  "sessionId": "sess_01JQ8X7K2V9M4B6P",
  "runId": "run_01JQ8X7M99Z11111",
  "interrupt": {
    "id": "int_01JQ8X88ABCD",
    "reason": "tool_approval",
    "message": "Approve merging pull request #42?",
    "toolCallId": "tc_991",
    "responseSchema": {
      "type": "object",
      "required": ["approved"],
      "properties": {
        "approved": { "type": "boolean" },
        "reason": { "type": "string" }
      }
    },
    "expiresAt": "2026-12-17T00:25:00Z"
  }
}
```

### 3.8 `LiveView` (`GET /v1/sessions/{sessionId}/views`) & `LiveViewToken` (`POST /views/{viewId}/token`)

`GET /views` returns metadata only (no credentials):

```json
{
  "viewId": "vw_01JQ8X7P44Z",
  "sessionId": "sess_01JQ8X7K2V9M4B6P",
  "kind": "vnc",
  "interactive": false,
  "status": "active",
  "metadata": {
    "width": 1280,
    "height": 800
  }
}
```

When the client is ready to connect to the media stream, it calls `POST /v1/sessions/{sessionId}/views/{viewId}/token` (returned with `Cache-Control: no-store`):

```json
{
  "viewId": "vw_01JQ8X7P44Z",
  "streamUrl": "wss://stream.example.com/v1/views/vw_01JQ8X7P44Z",
  "token": "eyJhbGciOiJFZERTQSIsInR5cCI6IkpXVCJ9...",
  "expiresAt": "2026-12-17T00:20:00Z"
}
```

- `kind`: `"vnc" | "terminal_pty"` (extensible). See [live-views.md](./live-views.md) for the wire protocol of each view type.
- `interactive`: Reserved for a future specification revision; **MUST be `false` in v1** (all v1 live views are view-only with no human takeover).
- `token`: Short-lived credential minted exclusively by `POST /views/{viewId}/token` and **never** emitted inside SSE event streams or `GET` responses.
- WebSocket authentication: browser clients offer `Sec-WebSocket-Protocol: live-view-v1, bearer.<token>`. The stream server MUST validate the token and reply with **only `Sec-WebSocket-Protocol: live-view-v1`** in its `101 Switching Protocols` response (never echoing `bearer.<token>` back, and always selecting a subprotocol offered by the client so browsers do not abort the handshake). Non-browser clients MAY pass `Authorization: Bearer <token>`. Tokens MUST NOT be placed in URL query strings.

### 3.9 `Artifact` (`GET /v1/sessions/{sessionId}/artifacts`)

```json
{
  "artifactId": "art_01JQ8X90XYZ",
  "sessionId": "sess_01JQ8X7K2V9M4B6P",
  "runId": "run_01JQ8X7M99Z11111",
  "name": "playwright-trace.zip",
  "mimeType": "application/zip",
  "sizeBytes": 1843200,
  "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
  "createdAt": "2026-12-17T00:12:38Z",
  "downloadUrl": "/v1/sessions/sess_01JQ8X7K2V9M4B6P/artifacts/art_01JQ8X90XYZ"
}
```

### 3.10 `Harness` & Login Schemas (`GET /v1/harnesses`)

Reports supported agent harnesses, their authentication state, and the models loaded dynamically from logged-in harnesses:

```json
{
  "harness": "claude",
  "displayName": "Claude Code",
  "status": "authenticated",
  "authMethods": ["api_key", "oauth"],
  "defaultModel": "claude-sonnet-4-6",
  "models": [
    {
      "modelId": "claude-sonnet-4-6",
      "name": "Claude Sonnet 4.6",
      "description": "Balanced coding and reasoning model."
    }
  ],
  "modelsRefreshedAt": "2026-12-31T09:30:00Z",
  "errorMessage": null
}
```

- `status`: `"authenticated" | "unauthenticated" | "expired" | "error"`. Unauthenticated harnesses return `models: []`.
- `authMethods`: Supported login methods for the harness (`"api_key"`, `"oauth"`).
- `defaultModel`: Default model reported by the harness when authenticated, or `null`.
- `models`: Models discovered dynamically from the harness's ACP session handshake.

Login request (`POST /v1/harnesses/{harness}/login`):

```json
{
  "method": "api_key",
  "apiKey": "sk-ant-..."
}
```

For `"oauth"`, omit `apiKey`/`token` (optionally supply `redirectUri`). A direct login returns `200 OK` with `status: "authenticated"` and the updated `harness`; an interactive 2-step OAuth login returns `202 Accepted` (`Cache-Control: no-store`):

```json
{
  "status": "pending",
  "loginId": "login_01JQ8X91ABCD",
  "authUrl": "https://auth.example.com/oauth/authorize?...",
  "expiresAt": "2026-12-31T09:40:00Z",
  "instructions": "Open authUrl in your browser and paste the authorization code or callback URL."
}
```

Completion request (`POST /v1/harnesses/{harness}/login/{loginId}/complete`):

```json
{
  "code": "4/0AY0e-g7...",
  "callbackUrl": "http://localhost:1455/callback?code=..."
}
```

Supply either `code` or `callbackUrl`. On success returns `200 OK` (`Cache-Control: no-store`) with `status: "authenticated"` and the refreshed `harness` (including discovered `models`).

---

## 4. Endpoint Reference

### 4.1 Discovery & Fleet

| Method & Path | Query / Headers | Response | Description |
| --- | --- | --- | --- |
| `GET /v1/capabilities` | — | `200 CapabilitiesResponse` | Declares backend capabilities and AG-UI version. |
| `GET /v1/profiles` | `?limit&cursor` | `200 { items: Profile[], nextCursor? }` | Lists runnable profiles, AG-UI `AgentCapabilities`, and lifecycle limits. |
| `GET /v1/harnesses` | — | `200 { items: Harness[] }` | Lists supported harnesses, auth status, and dynamically discovered models (`501` if `harnesses: false`). |
| `GET /v1/workspaces` | `?limit&cursor` | `200 { items: Workspace[], nextCursor? }` | Lists available repositories or local project directories (`501` if `workspaces: false`). |
| `GET /v1/interrupts` | `?sessionId&limit&cursor` | `200 { items: PendingInterrupt[], fleetSeq, nextCursor? }` | Fleet-wide inbox of currently pending interrupts awaiting user input. |
| `GET /v1/events` | `Last-Event-ID` or `?afterSeq` | `200 text/event-stream` | Global fleet SSE feed for dashboard sidebars (non-AG-UI). |

#### Global Fleet SSE (`GET /v1/events`)

Provides lightweight state-change notifications across all sessions so the frontend sidebar stays live without subscribing to every session's full event stream.

- **Starting position:** Calling `GET /v1/events` with **no** `Last-Event-ID` or `afterSeq` begins from the **current head** (live updates only; it does not replay historical fleet traffic). To synchronize race-free, fetch `GET /v1/sessions` (and `GET /v1/interrupts`), capture `fleetSeq` from the **first page**, and open `GET /v1/events?afterSeq=<fleetSeq>`.
- **Expired cursor:** If `afterSeq > 0 && afterSeq < prunedThroughSeq`, the server returns `410 CURSOR_EXPIRED` (`details: { "prunedThroughSeq": <int> }`) before opening the stream; the client re-fetches `GET /v1/sessions` + `GET /v1/interrupts` and resubscribes from the new `fleetSeq`.
- **`session.updated` semantics:** `session.updated` fires on **session creation, every status transition, and session close**. Its payload is a partial summary (`sessionId`, `status`, `activeRunId`, `pendingInterruptCount`), so clients encountering an unknown `sessionId` fetch the full `Session` via `GET /v1/sessions/{sessionId}`.

All 6 fleet event types and their `data` payload schemas:

```text
id: 104
event: session.updated
data: {"seq":104,"type":"session.updated","sessionId":"sess_01JQ8X7K2V9M4B6P","status":"running","activeRunId":"run_01JQ8X7M99Z11111","pendingInterruptCount":0,"timestamp":"2026-12-17T00:10:04Z"}

id: 105
event: run.updated
data: {"seq":105,"type":"run.updated","sessionId":"sess_01JQ8X7K2V9M4B6P","runId":"run_01JQ8X7M99Z11111","status":"running","timestamp":"2026-12-17T00:10:05Z"}

id: 106
event: interrupt.created
data: {"seq":106,"type":"interrupt.created","sessionId":"sess_01JQ8X7K2V9M4B6P","runId":"run_01JQ8X7M99Z11111","interruptId":"int_01JQ8X88ABCD","reason":"tool_approval","timestamp":"2026-12-17T00:11:12Z"}

id: 107
event: interrupt.resolved
data: {"seq":107,"type":"interrupt.resolved","sessionId":"sess_01JQ8X7K2V9M4B6P","runId":"run_01JQ8X88Z9999999","interruptId":"int_01JQ8X88ABCD","status":"resolved","timestamp":"2026-12-17T00:11:45Z"}

id: 108
event: view.updated
data: {"seq":108,"type":"view.updated","sessionId":"sess_01JQ8X7K2V9M4B6P","viewId":"vw_01JQ8X7P44Z","kind":"vnc","status":"active","timestamp":"2026-12-17T00:11:50Z"}

id: 109
event: artifact.created
data: {"seq":109,"type":"artifact.created","sessionId":"sess_01JQ8X7K2V9M4B6P","runId":"run_01JQ8X88Z9999999","artifactId":"art_01JQ8X90XYZ","name":"playwright-trace.zip","mimeType":"application/zip","timestamp":"2026-12-17T00:12:38Z"}
```

---

### 4.2 Sessions & Runs

#### `GET /v1/sessions`
List sessions with optional filters:
- Query params: `?status=running,awaiting_interrupt`, `?profile=...`, `?parentSessionId=...`, `?depth=<non-negative integer>`, `?workspaceId=...`, `?limit=50`, `?cursor=...`.
- Response: `200 { "items": [Session], "fleetSeq": 109, "nextCursor": "..." }`.

#### `POST /v1/sessions`
Strict **AG-UI 1.0 `RunAgentInput`** endpoint that creates a session (if `threadId` does not exist yet) and runs the requested turn. An unmodified stock AG-UI 1.0 client (e.g., `new HttpAgent({ url: "https://.../v1/sessions" })`) can point directly at this endpoint across multi-turn conversations and interrupt/resume flows with zero custom wrapper code. This holds for uninterrupted runs: AG-UI 1.0 has no stream resumption, so a client that wants to stop a run or recover from a dropped connection uses this API's `POST /cancel`, `GET /messages`, and `GET /events`.

- Headers:
  - `Idempotency-Key` (recommended)
  - `Accept: text/event-stream` *(AG-UI 1.0 HTTP-SSE default binding)* or `Accept: application/json` *(async fleet client mode)*
- Request body: **Strict AG-UI 1.0 `RunAgentInput`** (with optional session options carried in `forwardedProps.session`):

```json
{
  "protocolVersion": "1.0",
  "threadId": "sess_01JQ8X7K2V9M4B6P",
  "runId": "run_01JQ8X7M99Z11111",
  "messages": [
    {
      "id": "msg_1",
      "role": "user",
      "content": "Verify the checkout flow on staging and open a PR if tests fail."
    }
  ],
  "forwardedProps": {
    "session": {
      "profile": "e2e-browser",
      "harness": "claude",
      "model": "claude-sonnet-4-6",
      "workspace": {
        "workspaceId": "ws_checkout_app",
        "ref": "main",
        "branchPrefix": "feat"
      },
      "lifecycle": {
        "runTimeoutSeconds": 900,
        "idleTtlSeconds": 0,
        "maxLifetimeSeconds": 3600,
        "onIdle": "close"
      }
    }
  }
}
```

- **Session options (`forwardedProps.session`):** `forwardedProps` is AG-UI's application-defined channel, so this API reads only the single reserved key `session` (`{ profile?, harness?, model?, workspace?, lifecycle? }`) and never interprets any other key; the whole of `forwardedProps` is still passed through to the agent untouched.
- **Upsert-by-`threadId` & default fallback rules:**
  - `threadId` MUST match `^[A-Za-z0-9._-]{1,128}$` (`422 INVALID_INPUT` otherwise) and becomes the session's `sessionId`.
  - **New `threadId`:** Auto-creates the `Session` (`sessionId = threadId`) and starts `runId`. An omitted `forwardedProps`, or a `forwardedProps.session` or any of its `profile`, `harness`, `model`, `workspace`, or `lifecycle` members that is omitted or `null`, falls back to the backend's or profile's configured defaults (`default` profile, default authenticated harness and its `defaultModel`, default workspace, and default lifecycle). `forwardedProps` itself MUST NOT be `null` (AG-UI 1.0 forbids it; `422 INVALID_INPUT`). Selecting an unauthenticated harness returns `422 HARNESS_NOT_AUTHENTICATED`; selecting an unknown harness or a model not advertised for that harness returns `422 INVALID_INPUT`.
  - **Existing `threadId`:** Starts `runId` as the next run on the existing session (or resumes an interrupted run when `resume` is present); see the validation rules below. Session options are fixed at creation: supplying a different `profile`, `harness`, `model`, `workspace`, or `lifecycle` in `forwardedProps.session` on an already-existing session returns `422 INVALID_INPUT` (omitting them or repeating the original values is allowed, so a stock client configured with a static `forwardedProps.session` works on every turn). A `threadId` that belongs to a session the caller may not access returns `403 FORBIDDEN`; clients SHOULD generate unguessable IDs (UUID or ULID).
- **Content negotiation (`Accept`):**
  - **`Accept: text/event-stream`** (AG-UI 1.0 HTTP-SSE binding): Returns **`200 OK`** with `Content-Type: text/event-stream`, LF (`\n`) line endings, and one AG-UI 1.0 JSON event per `data:` frame (with `id: <seq>`), closing cleanly after `RUN_FINISHED` or `RUN_ERROR`.
  - **`Accept: application/json`**: Returns **`202 Accepted`** with `{ "session": Session, "run": Run }`; events stream on `GET /v1/sessions/{sessionId}/events`.
  - When `Accept` is absent or `*/*`, the response is `application/json`.
  - Structural/schema errors or invalid options fail **before `RUN_STARTED`** with `4xx` JSON (no stream opened). Per AG-UI 1.0, only malformed *known* fields are rejected; unrecognized members of the input are stripped and the run proceeds.
- **SSE response rules (`Accept: text/event-stream`):**
  - Each frame carries the same monotonic `id: <seq>` as `GET /events` (which standard AG-UI HTTP-SSE clients safely ignore per spec, and rich clients can use to continue on `GET /v1/sessions/{sessionId}/events` using `Last-Event-ID`).
  - **Every opened stream ends with a terminal event.** While the session is `queued` or `starting`, the server sends `: keepalive` comments until `RUN_STARTED`. A run that can never start (startup failure, cancellation, close, or lifetime expiry while `queued`) still ends the stream with an AG-UI terminal event rather than a silent disconnect.
  - The backend SHOULD omit `RUN_STARTED.input` on the `POST` response (the caller just submitted it, and stock AG-UI clients are not required to merge a trimmed echo by `id`), while `GET /events` echoes normalized `RUN_STARTED.input` for observers and Cold Attach.
  - Dropping the `POST` SSE connection is a truncation — the run continues executing on the backend.
  - Replaying an `Idempotency-Key` (or identical `threadId` + `runId` + body) attaches to that existing run's stream (replaying from its `RUN_STARTED`, and continuing live if still active) rather than starting a second run.
- **Validation on an existing session:**
  - If `status == "closed"` or `status == "error"` → `409 SESSION_CLOSED`.
  - If another run is currently `queued` or `running` → `409 RUN_ALREADY_ACTIVE`.
  - If `status == "hibernated"` → wakes the session automatically before starting the run. Waking is subject to the same admission as a new session: the session passes through `queued` (if no capacity is free) and `starting` before `running`.
  - `runId` uniqueness: re-submitting the same `runId` with an identical request body is an idempotent replay (even without `Idempotency-Key`); reusing an existing `runId` with a different request body returns `409 RUN_ID_CONFLICT`.
  - `messages` prefix validation: in v1 (`capabilities.historyEditing` is `false`), if `RunAgentInput.messages` diverges from the session's persisted message prefix, the backend rejects the request with `409 HISTORY_MISMATCH`. The comparison is by message `id` and order only (not content), using the IDs the backend emitted on the event stream, so a stock AG-UI client that received every prior run in full always passes. A client that missed part of a run (truncated stream) recovers the canonical history from `GET /v1/sessions/{sessionId}/messages`.
  - Resume: when the session is `awaiting_interrupt`, `resume` MUST cover every pending interrupt (`422 INVALID_INPUT` otherwise); `"resolved"` against an expired interrupt returns `410 INTERRUPT_EXPIRED`. Example resuming request (same `threadId`, new `runId`, full `messages` history):

```json
{
  "protocolVersion": "1.0",
  "threadId": "sess_01JQ8X7K2V9M4B6P",
  "runId": "run_01JQ8X88Z9999999",
  "messages": [
    {
      "id": "msg_1",
      "role": "user",
      "content": "Verify the checkout flow on staging and open a PR if tests fail."
    },
    {
      "id": "msg_2",
      "role": "assistant",
      "content": "I need permission to merge pull request #42."
    }
  ],
  "resume": [
    {
      "interruptId": "int_01JQ8X88ABCD",
      "status": "resolved",
      "payload": {
        "approved": true
      }
    }
  ]
}
```

#### `GET /v1/sessions/{sessionId}`
Returns `200 Session` (`404 NOT_FOUND` if unknown).

#### `GET /v1/sessions/{sessionId}/tree`
Returns `200 SessionTreeNode` rooted at `sessionId`, including any spawned child sessions.

#### `GET /v1/sessions/{sessionId}/messages`
Returns the canonical persisted AG-UI 1.0 `messages` history for a session (already stripped of `role: "activity"` messages) so a client answering from `/v1/interrupts` or attaching to a child session can construct a valid `RunAgentInput` without replaying the entire event stream:

```json
{
  "sessionId": "sess_01JQ8X7K2V9M4B6P",
  "latestRunId": "run_01JQ8X7M99Z11111",
  "seq": 88,
  "messages": [
    {
      "id": "msg_1",
      "role": "user",
      "content": "Verify the checkout flow on staging."
    },
    {
      "id": "msg_2",
      "role": "assistant",
      "content": "I need permission to merge pull request #42."
    }
  ]
}
```

- `latestRunId`: The last completed run incorporated into this snapshot (`null` if no run has completed yet).
- `seq`: The event sequence boundary of this snapshot:
  - When **no run is `running`**: the sequence number of `latestRunId`'s terminal event (`0` if no run has completed yet).
  - When a run is **`running`**: the snapshot reflects history **immediately before the active run's `RUN_STARTED`**, with `seq` set to `activeRun.startSeq - 1` (`0` if Run #1 is active).
- Following up immediately with `GET /v1/sessions/{sessionId}/events?afterSeq=<seq>` therefore begins cleanly at the active run's `RUN_STARTED` (satisfying AG-UI 1.0's `RUN_STARTED`-first rule with zero missed message or tool-call start frames), and clients merge `RUN_STARTED.input.messages` by `id`.

#### `GET /v1/sessions/{sessionId}/runs` & `GET /v1/sessions/{sessionId}/runs/{runId}`
- `GET /runs`: Returns `200 { "items": [Run], "nextCursor": "..." }`.
- `GET /runs/{runId}`: Returns `200 Run` (including validated `result`, `usage`, and `error`).

#### `POST /v1/sessions/{sessionId}/cancel`
Requests graceful cancellation of the currently active run **without closing the session** (unless `idleTtlSeconds == 0`, in which case idle expiry closes the session once cancellation completes).
- Optional request body: `{ "runId": "run_01JQ8X7M99Z11111" }`. When provided, cancellation applies only if `runId` is the currently active run (returning `409 RUN_NOT_ACTIVE` if it already finished or another run is active).
- If the session has no active run (`idle`, `hibernated`, or `awaiting_interrupt`) → returns `409 RUN_NOT_ACTIVE`. (To abandon an open interrupt, send `POST /v1/sessions` with `resume` `status: "cancelled"`.) If `closed` or `error` → `409 SESSION_CLOSED`.
- Behavior by run state:
  - **Active run is `queued`** (not yet started): the backend emits `RUN_STARTED` immediately followed by `RUN_FINISHED` (`outcome: { "type": "cancelled" }`) — a complete, valid AG-UI run — plus `run.updated` on `GET /v1/events` (and `session.updated` if `idleTtlSeconds == 0` closes the session). A client waiting on the `POST` SSE response therefore sees a clean cancelled outcome.
  - **Active run is `running`** (`RUN_STARTED` already emitted): the backend stops execution asynchronously, closes open AG-UI messages/tool calls/subagents in order, and emits `RUN_FINISHED` (`outcome: { "type": "cancelled" }`) on `/events` (plus fleet updates).
- Returns **`202 Accepted`** with `{ "session": Session, "run": Run }`.

#### `POST /v1/sessions/{sessionId}/close`
Permanently closes the session (`?cascade=true` by default to close any child sessions as well), cancels any active run (following the same `queued` vs. `running` semantics as `POST /cancel`), emits `interrupt.resolved` (`status: "cancelled"`) on `GET /v1/events` for any pending interrupts, and tears down execution resources.
- Idempotent: closing a session that is already `closed` returns `200` with the unchanged `Session`. A session in `error` can be closed.
- Returns `200 Session`.

#### `GET /v1/sessions/{sessionId}/events`
The primary **AG-UI 1.0 SSE stream** for observing, replaying, and reconnecting to a session.
- Headers / Query:
  - `Last-Event-ID: <seq>` (or `?afterSeq=<seq>`, default `0`).
  - `?compact=true|false` (default `true` for cold attach when `afterSeq == 0`).
- Response: `200 text/event-stream` with `Cache-Control: no-cache`, `X-Accel-Buffering: no`, LF (`\n`) line endings, periodic `: keepalive` comments, and one AG-UI 1.0 JSON event per SSE frame:

```text
id: 42
event: message
data: {"type":"TOOL_CALL_START","timestamp":1765930205123,"toolCallId":"tc_1","toolCallName":"read_file","parentMessageId":"msg_2"}
```

#### `GET /v1/sessions/{sessionId}/logs`
Raw diagnostic process/container logs (`?tail=N`, `?follow=true`) for low-level debugging alongside structured AG-UI events.
- Content negotiation: `Accept: text/event-stream` (or `?follow=true`) streams SSE log events; `Accept: text/plain` (default when `follow` is false) returns a `200 text/plain; charset=utf-8` snapshot.

---

### 4.3 Live Views & Artifacts (Capability-Gated)

Backends that do not enable these capabilities in `GET /v1/capabilities` return `501 CAPABILITY_UNSUPPORTED`.

| Method & Path | Response | Description |
| --- | --- | --- |
| `GET /v1/sessions/{sessionId}/views` | `200 { items: LiveView[] }` | Lists active live views (`vnc`, `terminal_pty`; see [live-views.md](./live-views.md)) without minting credentials. |
| `POST /v1/sessions/{sessionId}/views/{viewId}/token` | `200 LiveViewToken` (`Cache-Control: no-store`) | Mints a fresh short-lived viewer `token` and `streamUrl` for connecting to the view. |
| `GET /v1/sessions/{sessionId}/artifacts` | `200 { items: Artifact[], nextCursor? }` | Lists persisted artifacts produced across runs in this session. |
| `GET /v1/sessions/{sessionId}/artifacts/{artifactId}` | `302`, `200` bytes, or `200` JSON | By default redirects (`302`) or streams bytes for `fetch()` clients. With `Accept: application/json` (or `?redirect=false`), returns `200 { "artifactId": "...", "presignedUrl": "...", "expiresAt": "..." }` (`Cache-Control: no-store`) for browser `<a href>` / `<img>` elements. |

### 4.4 Harnesses & Models (Capability-Gated)

Backends with `capabilities.harnesses: false` return `501 CAPABILITY_UNSUPPORTED`.

| Method & Path | Response | Description |
| --- | --- | --- |
| `GET /v1/harnesses` | `200 { items: Harness[] }` | Lists supported harnesses, their authentication status, and dynamically discovered models. |
| `POST /v1/harnesses/{harness}/login` | `200` or `202 HarnessLoginResponse` (`Cache-Control: no-store`) | Logs into a harness directly (`api_key` → `200`) or starts an interactive 2-step OAuth flow (`oauth` → `202` with `loginId` and `authUrl`). |
| `POST /v1/harnesses/{harness}/login/{loginId}/complete` | `200 HarnessLoginResponse` (`Cache-Control: no-store`) | Completes a pending OAuth login with `code` or `callbackUrl`, stores credentials, and refreshes models. |
| `DELETE /v1/harnesses/{harness}/auth` | `204` | Clears stored credentials and cached models for the harness. |
| `POST /v1/harnesses/{harness}/models/refresh` | `200 Harness` | Re-probes the authenticated harness over ACP and updates its cached model catalog. |

---

## 5. AG-UI 1.0 Transport Binding, Replay & Interrupt Semantics

### 5.1 Transport Binding Contract (`POST` + `GET /events`)

Because background and multi-device sessions outlive any single browser tab (and child sessions are often started by parent agents rather than the UI directly), this API offers two bindings. `POST /v1/sessions` with `Accept: text/event-stream` is the standard AG-UI 1.0 **HTTP + SSE** binding. In addition, `POST /v1/sessions` (with `Accept: application/json`) paired with `GET /v1/sessions/{sessionId}/events` forms an AG-UI 1.0 **Custom Transport** binding that adds replay and reconnect, which the standard binding does not have. The following holds for both:

1. **Ordered, monotonic sequence numbers:** Every AG-UI event is assigned a strictly increasing integer `seq` (`1, 2, 3, ...`) per session and delivered in `seq` order. Sequence numbers are strictly increasing, though not guaranteed to be contiguous across retention pruning or on-the-fly compaction.
2. **Input delivery before `RUN_STARTED`:** The `POST` validates `RunAgentInput` synchronously before starting the run, and the emitted `RUN_STARTED` event echoes `input` so any viewer (even one that did not submit the `POST`) sees the prompt and context. To prevent quadratic ($O(N^2)$) replay payloads, backends SHOULD normalize `RUN_STARTED.input.messages` to only the new messages introduced by that run (prior turns already exist earlier in the session stream). **Clients MUST merge `RUN_STARTED.input.messages` into their local message list by `id`** (custom `AbstractAgent` implementations should merge by `id` rather than replacing the list, since trimmed inputs omit prior messages). Clients MUST NOT place secrets in `forwardedProps`, as `RUN_STARTED.input` is visible to all viewers of the session.
3. **Truncation vs. clean termination:** An SSE disconnect before `RUN_FINISHED` or `RUN_ERROR` is a **truncated connection** — the run keeps executing on the backend. Clients MUST NOT synthesize `RUN_FINISHED`; they reconnect using `Last-Event-ID`.
4. **Pre-stream input rejection:** Invalid `RunAgentInput` returns `4xx` JSON from the `POST` before `RUN_STARTED` is ever emitted.

### 5.2 Reconnect & Replay Behavior

All persisted events for a session (`seq = 1, 2, ...`) form **one logical AG-UI stream**, and `Last-Event-ID` / `?afterSeq=<seq>` is a transport-level continuation of that single logical stream (whereas a fresh connection without a cursor opens a new stream starting from `RUN_STARTED`).

- **Cold Attach (no `Last-Event-ID` / `afterSeq=0` — fresh app launch, reload, or second device):**
  - If the session has runs, the server replays from the earliest retained run (`RUN_STARTED` → events → `RUN_FINISHED`/`RUN_ERROR`, followed by the active run starting from its `RUN_STARTED` up to the latest `seq`), then transitions seamlessly into live events on the same SSE connection.
  - If the session's first run has not started yet (`queued` or `starting`), the server keeps the SSE stream open sending `: keepalive` comments until Run #1 begins and emits `RUN_STARTED` as the first event.
  - With `?compact=true` (default for cold attach), completed message deltas, reasoning deltas, and superseded state deltas may be compacted **on the fly in the Cold Attach response only** into consolidated frames stamped with the highest covered `seq`. Compaction never mutates stored events or advances `prunedThroughSeq`.
- **Warm Resume (`Last-Event-ID: <seq>` — temporary disconnect with local state in memory):**
  - The server streams strictly events with `seq > lastSeq` and transitions seamlessly into live events with zero duplicate frames.
  - **Expired cursor (`prunedThroughSeq`):** Backends track `prunedThroughSeq` (`0` when no events have been pruned). If `afterSeq > 0 && afterSeq < prunedThroughSeq`, `GET /events` returns **`410 CURSOR_EXPIRED`** (`details: { "prunedThroughSeq": <int> }`) before opening the stream. Note that `afterSeq == prunedThroughSeq` is always valid, even if sequence gaps follow it. On `410 CURSOR_EXPIRED`, the client clears its local run state and reconnects without `Last-Event-ID` to perform a Cold Attach.

### 5.3 Interrupt & Resume Flow

1. When a run requires human approval or external input, it terminates with:
   - `RUN_FINISHED` carrying `outcome: { "type": "interrupt", "interrupts": [ ... ] }`.
   - The session transitions to `status: "awaiting_interrupt"`.
2. The client discovers the interrupt either from the session's AG-UI stream or from the fleet-wide `GET /v1/interrupts` endpoint.
3. To answer, the client fetches the current history from `GET /v1/sessions/{sessionId}/messages` (if not already held locally) and sends a new `POST /v1/sessions` (same `threadId`, new `runId`) containing `RunAgentInput.resume`:
   - Every interrupt from the interrupted run MUST be covered in `resume` with either `status: "resolved"` (with `payload`) or `status: "cancelled"` (abandoned).
   - If `expiresAt` has passed, the client MUST abandon it with `status: "cancelled"`. Sending `"resolved"` after expiry fails with `410 INTERRUPT_EXPIRED`.

### 5.4 Live Views & Artifacts in the AG-UI Timeline

- **Live Views:** When an agent opens a live browser or terminal view, the backend emits an AG-UI `ACTIVITY_SNAPSHOT` (`activityType: "live_view"`, `content: { "viewId": "vw_...", "kind": "vnc", "status": "active" }`) with **no credentials inside the event**. The client calls `POST /v1/sessions/{sessionId}/views/{viewId}/token` to obtain the short-lived `streamUrl` + `token`.
- **Artifacts:** Produced files (screenshots, traces, reports, diffs) are referenced via `TOOL_CALL_RESULT` `ContentPart` URLs or `ACTIVITY_SNAPSHOT` (`activityType: "artifact"`) pointing to `/v1/sessions/{sessionId}/artifacts/{artifactId}`.
- Per AG-UI 1.0, clients MUST strip `role: "activity"` messages from `RunAgentInput.messages` before sending subsequent runs.

---

## 6. Frontend Integration Quick-Start (`AbstractAgent`)

A stock AG-UI 1.0 `HttpAgent` can point straight at `POST /v1/sessions` with zero custom code (using the backend's default profile, workspace, and lifecycle). For the full workspace experience (custom profiles, fleet sidebar, reconnectable streams, live views, and artifacts), a client follows a five-step lifecycle:

1. **Connect & Discover:**
   Call `GET /v1/capabilities`, `GET /v1/profiles`, `GET /v1/harnesses` (when `harnesses: true`), and `GET /v1/workspaces` (when `workspaces: true`). Use `capabilities` flags (e.g., `sessionTrees`, `interrupts`, `harnesses`, `liveViews`, `artifacts`) to enable or hide UI tabs dynamically.
2. **Subscribe to Fleet Updates:**
   Fetch `GET /v1/sessions` (paginating if needed, capturing `fleetSeq` from the **first page**) and `GET /v1/interrupts`, then open `GET /v1/events?afterSeq=<fleetSeq>` via `fetch()` SSE to keep the sidebar and interrupt badges synchronized without races.
3. **Implement a Custom `AbstractAgent`:**
   Subclass AG-UI's `AbstractAgent` to pair:
   - `POST /v1/sessions` (`Accept: application/json`) for every turn and resume, with session options in `forwardedProps.session` on the first.
   - `GET /v1/sessions/{sessionId}/events` (via `fetch()` SSE) to stream AG-UI 1.0 events, merging trimmed `RUN_STARTED.input.messages` by `id` and persisting the last received `id` (`seq`) so reconnects send `Last-Event-ID` (falling back to Cold Attach on `410 CURSOR_EXPIRED`).
4. **Render Interrupts & Resume:**
   When `RUN_FINISHED` arrives with `outcome.type === "interrupt"`, render a prompt/form from `interrupt.message` and `interrupt.responseSchema`. Fetch `GET /v1/sessions/{sessionId}/messages` if needed (e.g., when answering from `/v1/interrupts` or a child session), then call `POST /v1/sessions` with the same `threadId`, a new `runId`, and `resume` entries.
5. **Attach Live Views & Artifacts:**
   When a `live_view` activity appears (or the user opens the Views tab), call `POST /v1/sessions/{sessionId}/views/{viewId}/token` to retrieve the fresh `streamUrl` + `token` and connect using `Sec-WebSocket-Protocol`. List and download post-run files via `/v1/sessions/{sessionId}/artifacts`.
