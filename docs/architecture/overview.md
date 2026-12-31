# Architecture Overview

TARS runs autonomous coding and operations agents on Kubernetes. Each session runs in its own sandbox, with credentialed reasoning (**Brain**) and untrusted repository execution (**Hands**) in separate containers. Clients use the backend-agnostic contract in [`api-spec.md`](../api/api-spec.md).

## Components

```mermaid
flowchart LR
    Client["Client (Web / Tauri)"]
    Orch["tars-orchestrator"]
    Broker["tars-harness-broker"]
    PG[("PostgreSQL")]
    subgraph Sandbox["Session sandbox (one pod, one Kata VM)"]
        Brain["brain: runner + harness"]
        Hands["hands: MCP tool server"]
        WS[("workspace")]
        Brain -->|"MCP on localhost"| Hands
        Brain -.->|"read-only"| WS
        Hands -->|"read-write"| WS
    end
    Router["sandbox-router"]
    Proxy["tars-stream-proxy"]
    Store["Object storage"]

    Client -->|"REST + AG-UI SSE"| Orch
    Orch <--> PG
    Orch -->|"auth + model probe"| Broker
    Brain -->|"outbound WebSocket, raw ACP"| Orch
    Client -.->|"live views"| Proxy
    Proxy -.-> Router
    Router -.-> Hands
    Client -.->|"artifact downloads"| Store
```

| Component | Namespace | Role | Today |
| --- | --- | --- | --- |
| [`tars-orchestrator`](./components/orchestrator.md) | `agent-orchestrator` | Stateless control plane. Serves the API and `/mcp`, drives harnesses over ACP, translates to AG-UI. | Built; run once on a cluster, from the chart. |
| [`tars-harness-broker`](./components/harness-broker.md) | `agent-orchestrator` | Internal service for harness OAuth/API-key login and ephemeral ACP model probing. | Planned ([ADR 0020](./decisions/0020-harness-broker-auth-and-models.md)). |
| [Session sandbox](./components/session-sandbox.md) | `agent-sandboxes` | One per session: `brain` and `hands` containers sharing a workspace. Target: unified Brain fetches credential and session bundle on claim ([ADR 0019](./decisions/0019-harness-agnostic-profiles-and-runner.md)). | Built; run once on a cluster, without Kata. |
| [`tars-stream-proxy`](./components/stream-proxy.md) | `agent-orchestrator` | Verifies viewer tokens, forwards view-only streams. | New. |
| PostgreSQL (CloudNativePG) | `agent-orchestrator` | The only durable store; coordinates replicas. | Exists; new schema. |
| `agent-sandbox` controller, `sandbox-router` | `agent-sandbox-system` | Third-party. Manages sandboxes; the router carries live views. | Exists. |
| Object storage | external or in-cluster | Artifact bytes. | New. |

## Boundaries

| Boundary | Protocol | Detail |
| --- | --- | --- |
| Client ↔ orchestrator | REST + AG-UI 1.0 over SSE | [api-spec.md](../api/api-spec.md), [ADR 0001](./decisions/0001-ag-ui-client-protocol.md) |
| Orchestrator ↔ Brain | ACP over an outbound WebSocket | [ACP bridge](./protocols/acp-bridge.md) |
| Orchestrator ↔ harness broker | Internal HTTP (bearer auth) | [Harness broker](./components/harness-broker.md) |
| Brain ↔ Hands | MCP on `localhost` | [Hands](./components/hands.md) |
| Brain ↔ workspace | Read-only mount | [ADR 0008](./decisions/0008-brain-reads-natively.md) |
| Meta-Orchestrator Brain ↔ orchestrator | MCP at `/mcp` | [Control-plane MCP](./protocols/control-plane-mcp.md) |
| Client ↔ stream proxy | WebSocket (RFB or PTY) | [live-views.md](../api/live-views.md) |

## Life of a run

A client sends a second message to an existing session.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as Orchestrator replica A
    participant PG as PostgreSQL
    participant B as Orchestrator replica B (holds the relay)
    participant R as brain
    participant H as hands

    C->>A: POST /v1/sessions (RunAgentInput)
    A->>PG: insert run + command
    PG-->>B: wake-up
    B->>R: ACP session/prompt (new message only)
    R->>H: MCP tool calls on localhost
    Note over R: file reads go straight to the workspace
    R-->>B: ACP session/update
    B->>PG: append AG-UI events with seq
    PG-->>A: wake-up
    A-->>C: SSE events, id = seq
    R-->>B: prompt response
    B->>PG: append RUN_FINISHED, update run and session
    A-->>C: RUN_FINISHED, stream closes
```

Three properties shape most of the design:

- **Replicas meet only in PostgreSQL.** The one serving the client is usually not the one holding the sandbox's connection. See [high availability](./data/high-availability.md).
- **Every event is written before it is sent.** A client stream is a read of the log, live or replayed. See [events and replay](./data/events-and-replay.md).
- **The control plane has no route into a sandbox.** The Brain dials out. See [trust boundaries](./security/trust-boundaries.md).
