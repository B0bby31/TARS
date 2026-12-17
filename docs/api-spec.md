# Agent Orchestration API Specification (v1 — Draft)

> **Status:** Draft specification (v1 contract)  
> **Audience:** Frontend / client developers and backend implementers  
> **Wire Protocols:** HTTP REST + Server-Sent Events (SSE) + [AG-UI 1.0](https://docs.ag-ui.com/spec/1.0/index.md)

---

## 1. Overview

This specification defines a unified, backend-agnostic HTTP and SSE contract for orchestrating autonomous and interactive AI agents. The interaction with AI agents is done via the AG-UI 1.0 specification.

Key design properties:

- **Sessions:** The lifecycle of every agent is managed by a **Session** that executes one or more sequential **Runs** upon user/agent interaction. 
- **AG-UI 1.0 Conformance:** To each session, there is an associated `events` endpoints that is conformant to the AG-UI 1.0 specification.
- **Fleet:** In addition, there is the notion of **fleet** modelling all the concurrent **Sessions**. It has an `events` endpoint following our own spec. 
- **Reconnect & Multi-Viewer Safety:** Session and fleet SSE streams stamp every event with a monotonic integer `seq` (`id: <seq>`) and honor `Last-Event-ID`, allowing clients to close, refresh, sleep, or open multiple tabs without losing events.
- **Capability-Gated Extensions:** Optional features such as live media views (browser screencasts, interactive terminals) and downloadable artifacts are advertised via `GET /v1/capabilities` so frontends can enable UI panels dynamically without backend-specific branching.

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

> **Note on media & file URLs:** From the client's perspective, there is only one API entry point. `/views` returns a `stream_url` and `/artifacts` returns a `download_url` (or `302` redirect) so a backend can optionally serve heavy binary streams or downloads from the same server *or* offload them to dedicated media/storage endpoints without changing client code.

---

## 2. Conventions & Stability Rules

### 2.1 Base URL, Encoding & Timestamps

- All API routes are rooted under **`/v1`**.
- Request and response payloads use `application/json; charset=utf-8`, except SSE streams (`text/event-stream; charset=utf-8`), raw logs (`text/plain; charset=utf-8`), and binary artifact downloads.
- Control-plane / fleet REST timestamps use **RFC 3339 UTC** strings (e.g., `"2026-12-17T00:15:00Z"`).
- Embedded AG-UI 1.0 event `timestamp` fields follow AG-UI 1.0 (`integer` Unix epoch milliseconds within the JSON safe-integer range).

### 2.2 Field & Enum Casing

To preserve drop-in compatibility with AG-UI 1.0 schemas and SDKs while keeping the REST control plane idiomatic:

- **Fleet / Control-Plane REST objects** (`CapabilitiesResponse`, `Profile`, `Workspace`, `Session`, `Run`, `SessionTreeNode`, `LiveView`, `Artifact`, `ErrorEnvelope`, list envelopes) use **`snake_case` JSON keys** and **lowercase `snake_case` enum strings** (e.g., `"awaiting_interrupt"`, `"timed_out"`).
- **Embedded AG-UI 1.0 objects** (`RunAgentInput`, all AG-UI SSE events, `Interrupt`, `ResumeEntry`, `RunFinishedOutcome`, `AgentCapabilities`, `TokenUsage`) preserve exact **AG-UI 1.0 `camelCase` field names and enums verbatim** (e.g., `threadId`, `runId`, `protocolVersion`, `ResumeEntry.status` = `"resolved"` | `"cancelled"`).

### 2.3 Authentication & Identity

- All `/v1/*` requests require `Authorization: Bearer <token>`.
- Resources include an optional `created_by` string field identifying the authenticated principal when multi-user authentication is used.

### 2.4 Idempotency (`Idempotency-Key`)

- Clients SHOULD send an `Idempotency-Key: <uuid>` header on **`POST /v1/sessions`** and **`POST /v1/sessions/{session_id}/runs`**.
- Replaying the same `Idempotency-Key` with an identical request body returns the original `201` / `202` response instead of creating a duplicate session or run.
- Reusing a key with a different request payload returns `409 Conflict` (`IDEMPOTENCY_CONFLICT`).

### 2.5 Pagination Envelope

Every list endpoint returns a JSON object envelope — **never a bare JSON array** — so filters, metadata, and pagination remain additive:

```json
{
  "items": [],
  "next_cursor": "eyJjcmVhdGVkX2F0IjoiMjAyNi0xMi0xN1QwMDowMDowMFoifQ=="
}
```

- Query parameters: `?limit=50&cursor=<opaque>` (default `limit` is `50`; server may clamp to a documented maximum such as `200`).
- `next_cursor` is omitted when there are no further pages.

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
| `400` / `422` | `INVALID_INPUT` | Malformed JSON, invalid `RunAgentInput`, invalid lifecycle bounds, or `threadId` mismatch. |
| `401` | `UNAUTHENTICATED` | Missing or invalid Bearer token. |
| `403` | `FORBIDDEN` | Caller lacks permission for the target session, profile, or child spawn rule. |
| `404` | `NOT_FOUND` | Session, run, profile, workspace, interrupt, view, or artifact not found. |
| `409` | `SESSION_CLOSED` | Attempted to start a run, cancel, or attach a view on a `closed` session. |
| `409` | `RUN_ALREADY_ACTIVE` | Attempted `POST /runs` while another run in the session is `queued` or `running`. |
| `409` | `IDEMPOTENCY_CONFLICT` | `Idempotency-Key` reused with a different request payload. |
| `410` | `INTERRUPT_EXPIRED` | Resumed with `status: "resolved"` against an interrupt whose `expiresAt` has passed (must use `"cancelled"`). |
| `422` | `PROFILE_NOT_RUNNABLE` | Profile exists but cannot currently be scheduled or run. |
| `429` | `CONCURRENCY_LIMIT` | Concurrency or child-session quota exceeded when immediate rejection applies. |
| `501` | `CAPABILITY_UNSUPPORTED` | Requested optional endpoint (e.g., `views`, `artifacts`) is disabled on this backend. |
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
  "api_version": "1",
  "backend": "remote-sandbox",
  "version": "1.0.0",
  "event_protocol": "ag-ui/1.0",
  "capabilities": {
    "sessions": true,
    "session_trees": true,
    "hibernation": true,
    "interrupts": true,
    "workspaces": true,
    "artifacts": true,
    "ag_ui_direct_post_sse": true,
    "live_views": ["browser_cdp"]
  }
}
```

- `backend`: Opaque backend identifier string (for example, `"remote-sandbox"` or `"local-daemon"`). Frontends SHOULD gate behavior on `capabilities` flags rather than branching on `backend`.

### 3.2 `Profile` (`GET /v1/profiles`)

Describes an available agent configuration, embedding standard AG-UI 1.0 `AgentCapabilities` alongside lifecycle limits and orchestration metadata.

```json
{
  "name": "e2e-browser",
  "description": "Run end-to-end browser verification with live screencast streaming.",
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
      "maxExecutionTime": 1800000
    },
    "humanInTheLoop": {
      "supported": true,
      "approvals": true,
      "interrupts": true
    },
    "custom": {
      "live_views": ["browser_cdp"],
      "artifacts": true
    }
  },
  "output_schema": {
    "type": "object",
    "required": ["passed", "summary"],
    "properties": {
      "passed": { "type": "boolean" },
      "summary": { "type": "string" }
    }
  },
  "limits": {
    "default_run_timeout_seconds": 900,
    "max_run_timeout_seconds": 3600,
    "default_idle_ttl_seconds": 300,
    "max_idle_ttl_seconds": 1800,
    "max_lifetime_seconds": 14400
  },
  "orchestration": {
    "allow_spawn": false,
    "allowed_child_profiles": [],
    "max_children": 0
  },
  "metadata": {
    "read_only": false
  }
}
```

### 3.3 `Workspace` (`GET /v1/workspaces`)

Represents a repository or project directory registered with the backend.

```json
{
  "workspace_id": "ws_checkout_app",
  "name": "acme/checkout-app",
  "kind": "git_remote",
  "location": "https://github.com/acme/checkout-app.git",
  "default_ref": "main",
  "metadata": {}
}
```

- `kind`: `"git_remote"` or `"local_path"`.
- `location`: Remote repository URL (for `"git_remote"`) or absolute local path (for `"local_path"`).

### 3.4 `Session`

A `Session` maps 1-to-1 to an AG-UI 1.0 `threadId` and hosts zero or more sequential `Run`s.

```json
{
  "session_id": "sess_01JQ8X7K2V9M4B6P",
  "parent_session_id": "sess_01JQ8X61A0000001",
  "depth": 1,
  "profile": "e2e-browser",
  "status": "running",
  "workspace": {
    "workspace_id": "ws_checkout_app",
    "repo_url": "https://github.com/acme/checkout-app.git",
    "ref": "main",
    "branch_prefix": "feat",
    "branch_name": "feat/sess_01JQ8X7K2V9M4B6P"
  },
  "lifecycle": {
    "run_timeout_seconds": 900,
    "idle_ttl_seconds": 300,
    "max_lifetime_seconds": 14400,
    "on_idle": "close"
  },
  "active_run_id": "run_01JQ8X7M99Z11111",
  "latest_run_id": "run_01JQ8X7M99Z11111",
  "pending_interrupt_count": 0,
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
  "created_by": "alex",
  "created_at": "2026-12-17T00:10:00Z",
  "started_at": "2026-12-17T00:10:04Z",
  "last_activity_at": "2026-12-17T00:12:30Z",
  "expires_at": "2026-12-17T04:10:00Z",
  "closed_at": null,
  "error_message": null,
  "runtime": {
    "backend_id": "worker-98f21a"
  }
}
```

- `workspace`: Optional. Omitted for profiles that do not operate on a codebase (e.g., orchestrators or standalone research/browser agents).
- `runtime`: Optional opaque map for backend-specific diagnostic identifiers (never required by the client).

#### Lifecycle Clocks (`lifecycle`)

Three explicit clocks govern session longevity without ambiguity:

1. **`run_timeout_seconds`**: Maximum wall-clock duration of a single active `Run`. Exceeding it transitions the active `Run` to `timed_out` and emits `RUN_ERROR`.
2. **`idle_ttl_seconds`**: How long the session remains warm in `idle` state *after* a run finishes before applying `on_idle`:
   - **`0`**: Ephemeral one-shot behavior — the session closes and releases its execution resources immediately once Run #1 reaches a terminal state.
   - **`> 0`**: Keeps the session warm after completion so a user can inspect views or submit follow-up runs.
   - **`on_idle`**: `"close"` (terminates the session) or `"hibernate"` (releases active compute while preserving conversation state so a subsequent `POST /runs` transparently resumes it).
3. **`max_lifetime_seconds`**: Hard upper bound from `created_at` (capped by the profile's `limits.max_lifetime_seconds`).

#### Session `status` State Machine

| `status` | Meaning |
| --- | --- |
| `queued` | Waiting for scheduling capacity. |
| `starting` | Provisioning execution environment and agent process. |
| `idle` | Warm and ready for a new `POST /runs` (`active_run_id` is `null`). |
| `running` | Actively executing `active_run_id`. |
| `awaiting_interrupt` | Latest run ended with AG-UI `outcome.type == "interrupt"`; waiting for a resuming run. |
| `hibernated` | Execution compute released; conversation state persisted and resumable on next `POST /runs`. |
| `closed` | Permanently terminated (`closed_at` set). |
| `error` | Unrecoverable startup or backend failure (`error_message` set). |

### 3.5 `Run`

Represents a single execution turn inside a `Session` (maps 1-to-1 to AG-UI 1.0 `runId`):

```json
{
  "run_id": "run_01JQ8X7M99Z11111",
  "session_id": "sess_01JQ8X7K2V9M4B6P",
  "parent_run_id": null,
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
  "created_at": "2026-12-17T00:10:00Z",
  "started_at": "2026-12-17T00:10:04Z",
  "finished_at": "2026-12-17T00:12:41Z"
}
```

- `status`: `"queued" | "running" | "succeeded" | "interrupted" | "cancelled" | "failed" | "timed_out"`.
- `outcome`: Exact AG-UI 1.0 `RunFinishedOutcome` union (`{ "type": "success", "pendingToolCallIds"?: [...] }`, `{ "type": "interrupt", "interrupts": [...] }`, or `{ "type": "cancelled" }`), present when the run ended via `RUN_FINISHED`.
- `result`: Optional structured JSON result (validated against the profile's `output_schema` when defined).

### 3.6 `SessionTreeNode` (`GET /v1/sessions/{session_id}/tree`)

```json
{
  "session": {
    "session_id": "sess_01JQ8X61A0000001",
    "depth": 0,
    "profile": "orchestrator",
    "status": "running"
  },
  "children": [
    {
      "session": {
        "session_id": "sess_01JQ8X7K2V9M4B6P",
        "parent_session_id": "sess_01JQ8X61A0000001",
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
  "session_id": "sess_01JQ8X7K2V9M4B6P",
  "run_id": "run_01JQ8X7M99Z11111",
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

### 3.8 `LiveView` (`GET /v1/sessions/{session_id}/views`)

```json
{
  "view_id": "vw_01JQ8X7P44Z",
  "session_id": "sess_01JQ8X7K2V9M4B6P",
  "kind": "browser_cdp",
  "interactive": false,
  "status": "active",
  "stream_url": "wss://stream.example.com/v1/views/vw_01JQ8X7P44Z",
  "token": "eyJhbGciOiJFZERTQSIsInR5cCI6IkpXVCJ9...",
  "expires_at": "2026-12-17T00:20:00Z",
  "metadata": {
    "mime_type": "image/jpeg",
    "width": 1280,
    "height": 800
  }
}
```

- `kind`: `"browser_cdp" | "terminal_pty" | "vnc"` (extensible).
- `token`: Short-lived credential minted on demand by `GET /views`. Tokens are **never** emitted inside SSE event streams.

### 3.9 `Artifact` (`GET /v1/sessions/{session_id}/artifacts`)

```json
{
  "artifact_id": "art_01JQ8X90XYZ",
  "session_id": "sess_01JQ8X7K2V9M4B6P",
  "run_id": "run_01JQ8X7M99Z11111",
  "name": "playwright-trace.zip",
  "mime_type": "application/zip",
  "size_bytes": 1843200,
  "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
  "created_at": "2026-12-17T00:12:38Z",
  "download_url": "/v1/sessions/sess_01JQ8X7K2V9M4B6P/artifacts/art_01JQ8X90XYZ"
}
```

---

## 4. Endpoint Reference

### 4.1 Discovery & Fleet

| Method & Path | Query / Headers | Response | Description |
| --- | --- | --- | --- |
| `GET /v1/capabilities` | — | `200 CapabilitiesResponse` | Declares backend capabilities and AG-UI version. |
| `GET /v1/profiles` | `?limit&cursor` | `200 { items: Profile[], next_cursor? }` | Lists runnable profiles, AG-UI `AgentCapabilities`, and lifecycle limits. |
| `GET /v1/workspaces` | `?limit&cursor` | `200 { items: Workspace[], next_cursor? }` | Lists available repositories or local project directories. |
| `GET /v1/interrupts` | `?status=pending&session_id&limit&cursor` | `200 { items: PendingInterrupt[], next_cursor? }` | Fleet-wide inbox of interrupts awaiting user input. |
| `GET /v1/events` | `Last-Event-ID` or `?after_seq` | `200 text/event-stream` | Global fleet SSE feed for dashboard sidebars (non-AG-UI). |

#### Global Fleet SSE (`GET /v1/events`)

Provides lightweight state-change notifications across all sessions so the frontend sidebar stays live without subscribing to every session's full event stream:

```text
id: 104
event: session.updated
data: {"seq":104,"type":"session.updated","session_id":"sess_01JQ8X7K2V9M4B6P","status":"running","active_run_id":"run_01JQ8X7M99Z11111","timestamp":"2026-12-17T00:10:04Z"}

id: 105
event: interrupt.created
data: {"seq":105,"type":"interrupt.created","session_id":"sess_01JQ8X7K2V9M4B6P","run_id":"run_01JQ8X7M99Z11111","interrupt_id":"int_01JQ8X88ABCD","reason":"tool_approval","timestamp":"2026-12-17T00:11:12Z"}
```

Fleet event types: `session.updated`, `run.updated`, `interrupt.created`, `interrupt.resolved`, `view.updated`, `artifact.created`.

---

### 4.2 Sessions & Runs

#### `GET /v1/sessions`
List sessions with optional filters:
- Query params: `?status=running,awaiting_interrupt`, `?profile=...`, `?parent_session_id=...`, `?depth=0|1`, `?workspace_id=...`, `?limit=50`, `?cursor=...`.
- Response: `200 { "items": [Session], "next_cursor": "..." }`.

#### `POST /v1/sessions`
Create a new session, optionally starting its first run immediately.

- Headers: `Idempotency-Key` (recommended).
- Request body:

```json
{
  "profile": "e2e-browser",
  "workspace": {
    "workspace_id": "ws_checkout_app",
    "ref": "main",
    "branch_prefix": "feat"
  },
  "lifecycle": {
    "run_timeout_seconds": 900,
    "idle_ttl_seconds": 0,
    "max_lifetime_seconds": 3600,
    "on_idle": "close"
  },
  "initial_run": {
    "protocolVersion": "1.0",
    "runId": "run_01JQ8X7M99Z11111",
    "messages": [
      {
        "id": "msg_1",
        "role": "user",
        "content": "Verify the checkout flow on staging and open a PR if tests fail."
      }
    ]
  }
}
```

- `initial_run` rules:
  - Accepts AG-UI 1.0 `RunAgentInput`, except `threadId` is omitted (or empty) because the server assigns `session_id`; `runId` is optional and server-generated if omitted.
  - When `initial_run` is provided: returns **`202 Accepted`** with `{ "session": Session, "run": Run }`.
  - When `initial_run` is omitted: returns **`201 Created`** with `{ "session": Session, "run": null }` and provisions the session into `idle`.

#### `GET /v1/sessions/{session_id}`
Returns `200 Session` (`404 NOT_FOUND` if unknown).

#### `GET /v1/sessions/{session_id}/tree`
Returns `200 SessionTreeNode` rooted at `session_id`, including any spawned child sessions.

#### `POST /v1/sessions/{session_id}/runs`
Starts a new run (or resumes an interrupted run) inside an existing session.

- Headers:
  - `Idempotency-Key` (recommended)
  - `Accept: application/json` *(default async mode)* or `Accept: text/event-stream` *(optional stock AG-UI 1.0 HTTP-SSE binding)*
- Request body: **Strict AG-UI 1.0 `RunAgentInput`**:

```json
{
  "protocolVersion": "1.0",
  "threadId": "sess_01JQ8X7K2V9M4B6P",
  "runId": "run_01JQ8X88Z9999999",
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

- Behavior:
  - `threadId` MUST match `{session_id}` (`422 INVALID_INPUT` otherwise).
  - Structural/schema errors, uncovered interrupts, or expired `"resolved"` interrupts fail **before `RUN_STARTED`** with `422` / `410` (never opening a run stream).
  - If `status == "closed"` → `409 SESSION_CLOSED`.
  - If another run is currently `queued` or `running` → `409 RUN_ALREADY_ACTIVE`.
  - If `status == "hibernated"` → wakes the session automatically before starting the run.
  - With `Accept: application/json`: returns **`202 Accepted`** with `{ "run": Run }`; events stream on `GET /v1/sessions/{session_id}/events`.
  - With `Accept: text/event-stream` (when `ag_ui_direct_post_sse` capability is `true`): streams AG-UI 1.0 SSE events for this run directly on the `POST` response.

#### `GET /v1/sessions/{session_id}/runs` & `GET /v1/sessions/{session_id}/runs/{run_id}`
- `GET /runs`: Returns `200 { "items": [Run], "next_cursor": "..." }`.
- `GET /runs/{run_id}`: Returns `200 Run` (including validated `result` and `usage`).

#### `POST /v1/sessions/{session_id}/cancel`
Cancels the currently active run **without closing the session** (unless `idle_ttl_seconds == 0`, in which case idle expiry closes the session afterward).
- Closes any open AG-UI messages/tool calls/subagents in order and emits `RUN_FINISHED` with `outcome: { "type": "cancelled" }`.
- Returns `200 { "session": Session, "run": Run }`.

#### `POST /v1/sessions/{session_id}/close`
Permanently closes the session (`?cascade=true` by default to close any child sessions as well), cancels any active run, and tears down execution resources.
- Returns `200 Session`.

#### `GET /v1/sessions/{session_id}/events`
The primary **AG-UI 1.0 SSE stream** for observing, replaying, and reconnecting to a session.
- Headers / Query:
  - `Last-Event-ID: <seq>` (or `?after_seq=<seq>`, default `0`).
  - `?compact=true|false` (default `true` for cold attach when `after_seq == 0`).
- Response: `200 text/event-stream` with `Cache-Control: no-cache`, `X-Accel-Buffering: no`, periodic `: keepalive` comments, and one AG-UI 1.0 JSON event per SSE frame:

```text
id: 42
event: message
data: {"type":"TOOL_CALL_START","timestamp":1765930205123,"toolCallId":"tc_1","toolCallName":"read_file","parentMessageId":"msg_2"}
```

#### `GET /v1/sessions/{session_id}/logs`
Raw diagnostic process/container logs (`?tail=N`, `?follow=true`) as `text/plain` or SSE, useful for low-level debugging alongside structured AG-UI events.

---

### 4.3 Live Views & Artifacts (Capability-Gated)

Backends that do not enable these capabilities in `GET /v1/capabilities` return `501 CAPABILITY_UNSUPPORTED`.

| Method & Path | Response | Description |
| --- | --- | --- |
| `GET /v1/sessions/{session_id}/views` | `200 { items: LiveView[] }` | Lists active live views (`browser_cdp`, `terminal_pty`, `vnc`) and mints fresh short-lived viewer tokens + `stream_url`. |
| `GET /v1/sessions/{session_id}/artifacts` | `200 { items: Artifact[], next_cursor? }` | Lists persisted artifacts produced across runs in this session. |
| `GET /v1/sessions/{session_id}/artifacts/{artifact_id}` | `302 Found` or `200` byte stream | Redirects to a presigned download URL or streams the artifact file. |

---

## 5. AG-UI 1.0 Transport Binding, Replay & Interrupt Semantics

### 5.1 Transport Binding Contract (`POST /runs` + `GET /events`)

Because background and multi-device sessions outlive any single browser tab (and child sessions are often started by parent agents rather than the UI directly), this API implements AG-UI 1.0's **Custom Transport** binding across `POST /v1/sessions/{id}/runs` and `GET /v1/sessions/{id}/events`:

1. **Ordered, complete delivery:** Every AG-UI event is assigned a strictly increasing integer `seq` (`1, 2, 3, ...`) per session and delivered in `seq` order.
2. **Input delivery before `RUN_STARTED`:** `POST /runs` validates `RunAgentInput` synchronously before starting the run, and the emitted `RUN_STARTED` event echoes `input` so any viewer (even one that did not submit the `POST`) sees the prompt and context.
3. **Truncation vs. clean termination:** An SSE disconnect before `RUN_FINISHED` or `RUN_ERROR` is a **truncated connection** — the run keeps executing on the backend. Clients MUST NOT synthesize `RUN_FINISHED`; they reconnect using `Last-Event-ID`.
4. **Pre-stream input rejection:** Invalid `RunAgentInput` returns `4xx` JSON from `POST /runs` before `RUN_STARTED` is ever emitted.

### 5.2 Reconnect & Replay Behavior

Per AG-UI 1.0, a fresh stream MUST begin with `RUN_STARTED` (or `RUN_ERROR`).

- **Cold Attach (no `Last-Event-ID` / `after_seq=0` — fresh app launch, reload, or second device):**
  - The server replays the session's history from `seq = 1` (each completed run `RUN_STARTED` → events → `RUN_FINISHED`/`RUN_ERROR`, followed by the active run starting from its `RUN_STARTED` up to the latest `seq`), then transitions seamlessly into live events on the same SSE connection.
  - With `?compact=true` (default for cold attach), completed message deltas, reasoning deltas, and superseded state deltas may be compacted into consolidated frames stamped with the highest covered `seq`.
- **Warm Resume (`Last-Event-ID: <seq>` — temporary disconnect with local state in memory):**
  - The server streams strictly events with `seq > last_seq` and transitions seamlessly into live events with zero duplicate frames.
  - If a client encounters inconsistent local state, it clears its in-memory run state and reconnects without `Last-Event-ID` to perform a Cold Attach.

### 5.3 Interrupt & Resume Flow

1. When a run requires human approval or external input, it terminates with:
   - `RUN_FINISHED` carrying `outcome: { "type": "interrupt", "interrupts": [ ... ] }`.
   - The session transitions to `status: "awaiting_interrupt"`.
2. The client discovers the interrupt either from the session's AG-UI stream or from the fleet-wide `GET /v1/interrupts` endpoint.
3. To answer, the client sends a new `POST /v1/sessions/{id}/runs` containing `RunAgentInput.resume`:
   - Every interrupt from the interrupted run MUST be covered in `resume` with either `status: "resolved"` (with `payload`) or `status: "cancelled"` (abandoned).
   - If `expiresAt` has passed, the client MUST abandon it with `status: "cancelled"`. Sending `"resolved"` after expiry fails with `410 INTERRUPT_EXPIRED`.

### 5.4 Live Views & Artifacts in the AG-UI Timeline

- **Live Views:** When an agent opens a live browser or terminal view, the backend emits an AG-UI `ACTIVITY_SNAPSHOT` (`activityType: "live_view"`, `content: { "view_id": "vw_...", "kind": "browser_cdp", "status": "active" }`) with **no credentials inside the event**. The client calls `GET /v1/sessions/{id}/views` to obtain the short-lived `stream_url` + `token`.
- **Artifacts:** Produced files (screenshots, traces, reports, diffs) are referenced via `TOOL_CALL_RESULT` `ContentPart` URLs or `ACTIVITY_SNAPSHOT` (`activityType: "artifact"`) pointing to `/v1/sessions/{id}/artifacts/{artifact_id}`.
- Per AG-UI 1.0, clients MUST strip `role: "activity"` messages from `RunAgentInput.messages` before sending subsequent runs.

---

## 6. Frontend Integration Quick-Start (`AbstractAgent`)

A client implementing this specification follows a five-step lifecycle:

1. **Connect & Discover:**
   Call `GET /v1/capabilities`, `GET /v1/profiles`, and `GET /v1/workspaces`. Use `capabilities` flags (e.g., `session_trees`, `interrupts`, `live_views`, `artifacts`) to enable or hide UI tabs dynamically.
2. **Subscribe to Fleet Updates:**
   Open `GET /v1/events` (SSE) to keep the sessions sidebar, run status badges, and pending-interrupt counters updated in real time.
3. **Implement a Custom `AbstractAgent`:**
   Subclass AG-UI's `AbstractAgent` to pair:
   - `POST /v1/sessions/{id}/runs` (`Accept: application/json`) to enqueue turns/resumes.
   - `GET /v1/sessions/{id}/events` to stream AG-UI 1.0 events, persisting the last received `id` (`seq`) so reconnects send `Last-Event-ID`.
4. **Render Interrupts & Resume:**
   When `RUN_FINISHED` arrives with `outcome.type === "interrupt"`, render a prompt/form from `interrupt.message` and `interrupt.responseSchema`, then call `POST /v1/sessions/{id}/runs` with `resume` entries.
5. **Attach Live Views & Artifacts:**
   When a `live_view` activity appears (or the user opens the Views tab), call `GET /v1/sessions/{id}/views` to retrieve the fresh `stream_url` + `token` and connect directly to the media stream. List and download post-run files via `/v1/sessions/{id}/artifacts`.
