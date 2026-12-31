# 0020: Dedicated harness broker for authentication and dynamic model discovery

## Context

Operators need API endpoints to log into `agy` and `claude` (supporting both direct API keys/tokens and interactive 2-step headless OAuth), users need to choose `harness` and `model` when starting a session, and available models must be loaded dynamically from logged-in harnesses. `tars-orchestrator` is a minimal `distroless/static` Go binary holding PostgreSQL credentials, Kubernetes cluster access, and signing keys; it must not execute untrusted third-party glibc harness binaries.

## Decision

- **Introduce `tars-harness-broker` as a dedicated sub-microservice** in `agent-orchestrator`, built on `gcr.io/distroless/cc-debian13:nonroot` with `tars-harness-broker`, `claude-agent-acp` + `claude`, and `agy`. It holds **no** database credentials, **no** Kubernetes RBAC, **no** workspace tokens, and **no** viewer signing keys.
- **Orchestrator exposes `/v1/harnesses*` and delegates execution to the broker.** Public routes sit behind normal API authentication (gated by `capabilities.harnesses`, a required flag in `CapabilitiesResponse`) and call the broker over an authenticated internal HTTP channel (`TARS_HARNESS_BROKER_URL` + shared internal token):
  - Direct login (`api_key`: `ANTHROPIC_API_KEY`, `CLAUDE_CODE_OAUTH_TOKEN`, `GEMINI_API_KEY`): the broker validates the credential; `tars-orchestrator` persists it as a Kubernetes Secret in `agent-orchestrator` (`tars-harness-cred-<harness>`, or in memory in dev mode).
  - Interactive headless 2-step OAuth (`POST /v1/harnesses/{harness}/login` → `{ loginId, status: "pending", authUrl, expiresAt, instructions }` → `POST /v1/harnesses/{harness}/login/{loginId}/complete` with `code` or `callbackUrl`): runs in an isolated temporary home directory inside `tars-harness-broker` with a bounded TTL; on completion the broker returns the serialized credential payload once to `tars-orchestrator`, which persists the Secret and removes the temp directory.
- **Dynamic model discovery runs through ACP in the broker.** On login completion, on explicit refresh (`POST /v1/harnesses/{harness}/models/refresh`), and on a periodic leader-elected TTL refresh, `tars-orchestrator` passes the stored credential to `tars-harness-broker`. The broker spawns the harness in an empty temp directory (`tools: []`, no MCP servers), runs ACP `initialize` → `session/new`, reads `models.availableModels` and/or `configOptions` (category `model`) plus the default model, terminates the process group immediately, and returns the catalog. `tars-orchestrator` caches it in PostgreSQL (`harness_catalog`) so every replica serves the same list.
- **Per-session `harness` and `model` selection.** `SessionOptions` (`forwardedProps.session`) gains optional `harness` and `model` fields; `Session` carries required `harness` and nullable `model`; and `/mcp` `spawn_session` gains optional `harness` and `model` (inheriting from the parent when omitted). An unauthenticated harness fails with `422 HARNESS_NOT_AUTHENTICATED`; an unknown harness or model fails with `422 INVALID_INPUT`. Omitting them falls back to profile or backend defaults so unmodified AG-UI 1.0 clients stay compatible.

## Consequences

- **Intentional breaking revision to v1:** requiring `capabilities.harnesses` and `Session.harness` (and making `Session.model` nullable) replaces v1's harness-coupled contract cleanly; there are no external clients relying on the old shape.
- `tars-orchestrator` stays minimal (`distroless/static`) and never runs third-party harness binaries.
- Short-lived pending OAuth flows live in `tars-harness-broker` memory (single replica by default, or sticky routing); persisted credentials and the discovered model catalog are HA across all orchestrator replicas.
- Newly released provider models appear automatically without image rebuilds or orchestrator restarts.
- Unauthenticated harnesses cannot be selected and advertise an empty `models` list.
