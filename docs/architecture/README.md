# TARS Architecture

How TARS implements the contract in [`../api/`](../api/api-spec.md) on Kubernetes, and the order it gets built in.

> **Status:** the design of a contract-first rebuild, part built. The earlier task API (`/v1/tasks`) is gone. Text marked **Today** says how far the code has got; the [plan](./implementation-plan.md) says what is left and what has not been verified.

## Reading order

1. [overview.md](./overview.md): components, boundaries, the path of one run.
2. [decisions/](./decisions/README.md): why the design is shaped this way.
3. [implementation-plan.md](./implementation-plan.md): phases and exit criteria.
4. [harness-decoupling-plan.md](./harness-decoupling-plan.md): harness-agnostic profiles, unified Brain, login broker, and dynamic models.
5. [open-questions.md](./open-questions.md): what is not settled, and which phase it blocks.

Reference, as needed:

| Folder | Contents |
| --- | --- |
| [`components/`](./components/) | [Orchestrator](./components/orchestrator.md), [harness broker](./components/harness-broker.md), [session sandbox](./components/session-sandbox.md) with its [Brain](./components/brain.md) and [Hands](./components/hands.md) containers, [stream proxy](./components/stream-proxy.md) |
| [`protocols/`](./protocols/) | [ACP bridge](./protocols/acp-bridge.md), [control-plane MCP](./protocols/control-plane-mcp.md) |
| [`data/`](./data/) | [Data model](./data/data-model.md), [events and replay](./data/events-and-replay.md), [high availability](./data/high-availability.md) |
| [`security/`](./security/) | [Trust boundaries](./security/trust-boundaries.md), [credentials](./security/credentials.md) |
| [`operations/`](./operations/) | [Deployment](./operations/deployment.md), [testing](./operations/testing.md) |

## Conventions

- **The API spec is authoritative.** These documents link to [`api-spec.md`](../api/api-spec.md) and never redefine it.
- **Decisions live in [`decisions/`](./decisions/README.md).** Other documents say what is done and link there for why.

## Terms

| Term | Meaning |
| --- | --- |
| Session sandbox | The one pod a session runs in. |
| Brain | Its container that runs the agent harness and holds model credentials. |
| Hands | Its container that changes and executes repository code. |
| Harness | The third-party agent program (`agy` or Claude). |
| Runner | `tars-brain-runner`, TARS's own entrypoint in the Brain container. |
