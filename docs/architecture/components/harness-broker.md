# `tars-harness-broker`

A small internal sub-microservice that runs harness authentication flows and ephemeral ACP model probes on behalf of `tars-orchestrator` ([ADR 0020](../decisions/0020-harness-broker-auth-and-models.md)).

**Today:** planned; not yet built. See the [harness-decoupling plan](../harness-decoupling-plan.md) for phases and exit criteria.

## Trust boundary

`tars-harness-broker` exists so `tars-orchestrator` stays a minimal `distroless/static` binary and never executes untrusted third-party glibc harness binaries.

- **Namespace & image:** `agent-orchestrator`, `gcr.io/distroless/cc-debian13:nonroot`, read-only rootfs, no shell, non-root (`65532:65532`), shipping `tars-harness-broker`, `claude-agent-acp` + `claude`, and `agy`.
- **Holds nothing persistent:** no database credentials, no Kubernetes RBAC, no workspace tokens, no viewer signing keys.
- **Transient credentials only:** receives a credential only for the duration of a validation or probe call, or holds a pending OAuth session in an isolated temporary home directory until completion or expiry.
- **Network:**
  - Ingress: only `tars-orchestrator` on the authenticated internal port (`:8083`, bearer token shared via Secret).
  - Egress: DNS and `world:443` (model providers and OAuth endpoints only).

## Internal HTTP API

Every endpoint except `/healthz` requires the shared internal bearer token and sends `Cache-Control: no-store` on credential-bearing responses.

| Method & Path | Purpose |
| --- | --- |
| `POST /internal/validate` | Verify a direct credential (`api_key`: `ANTHROPIC_API_KEY`, `CLAUDE_CODE_OAUTH_TOKEN`, `GEMINI_API_KEY`) against the named harness and return normalized credential metadata. |
| `POST /internal/login/start` | Begin an interactive headless 2-step OAuth login for `claude` or `agy` in a fresh temp dir. Returns `{ loginId, authUrl, expiresAt, instructions }`. |
| `POST /internal/login/{loginId}/complete` | Finish a pending OAuth flow with `{ code }` or `{ callbackUrl }`. Returns the serialized credential payload once to `tars-orchestrator`, then deletes the temp dir. |
| `POST /internal/models` | Run an ephemeral ACP probe using the supplied credential and return `{ defaultModel, models: [{ modelId, name, description }] }`. |
| `GET /healthz` | Liveness check (no harness invocation). |

## Headless OAuth flow

1. `tars-orchestrator` calls `POST /internal/login/start` for `claude` or `agy`.
2. The broker creates a mode-`0700` temporary home directory, starts the harness's login flow in non-interactive/headless mode, captures the authorization URL and instructions, and stores the pending handle in memory keyed by `loginId` with a bounded TTL (default 10 minutes).
3. The user opens `authUrl` in their own browser and submits the authorization code or redirected callback URL to `POST /v1/harnesses/{harness}/login/{loginId}/complete`.
4. The broker forwards the code/callback to the pending process, waits for login files to settle, packs and sanitizes the credential payload (discarding stale settings, MCP configs, rules, skills, and symlinks outside the temp dir), destroys the temp dir, and returns the payload once to `tars-orchestrator`.
5. `tars-orchestrator` persists the payload in a Kubernetes Secret (`tars-harness-cred-<harness>` in `agent-orchestrator`) and immediately triggers a model refresh. Expired or abandoned temp directories are reaped by a timer inside the broker.

## Dynamic model discovery

1. `tars-orchestrator` invokes `POST /internal/models` with the harness name and its stored credential on login completion, on explicit `POST /v1/harnesses/{harness}/models/refresh`, and on a periodic leader-elected TTL refresh.
2. The broker stages the credential into a fresh empty temp directory and starts the harness in ACP mode with `tools: []`, no MCP servers, and no workspace contents, in its own process group.
3. It performs ACP `initialize` → `session/new`, reads `models.availableModels` (and `currentModelId`) and/or `configOptions` entries with `category: "model"`, and immediately kills the process group and removes the temp directory.
4. `tars-orchestrator` stores the result in PostgreSQL (`harness_catalog`) so all orchestrator replicas serve the same catalog.

## Availability

Pending OAuth login state lives in memory in the broker. Deploy a single replica by default (or use sticky routing on `loginId` if scaled). Already-authenticated credentials (Kubernetes Secrets) and discovered model catalogs (PostgreSQL) are fully HA across all orchestrator replicas.
