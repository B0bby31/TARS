# Harness-Decoupling & Dynamic Models Plan

Phased implementation plan for [ADR 0019](../architecture/decisions/0019-harness-agnostic-profiles-and-runner.md) and [ADR 0020](../architecture/decisions/0020-harness-broker-auth-and-models.md): harness-agnostic `AgentProfile`s, a unified runtime-selecting `tars-brain-runner`, `tars-harness-broker` login endpoints, per-session `harness`/`model` selection, and dynamically loaded models.

**Today:** Stage 1 (ADRs, architecture docs, and API contract updates in `docs/api/api-spec.md` and `docs/api/openapi.yaml`) is written. No Go code, CRDs, generated types, Dockerfiles, or Helm templates have been changed yet.

## Phases

```mermaid
flowchart LR
    A["A Contract, CRD & Data Model"] --> B["B Unified Brain & On-Claim Bootstrap"]
    A --> C["C tars-harness-broker"]
    B --> D["D Orchestrator /v1/harnesses & Model Wiring"]
    C --> D
    D --> E["E Helm Chart, Manifests, CI & Conformance"]
```

| Phase | Outcome | Key targets |
| --- | --- | --- |
| A | Updated generated Go API types, harness-agnostic `AgentProfile` CRD, store schema & migration. | `pkg/api/types_gen.go`, `pkg/apis/tars/v1alpha1/types.go`, `deploy/crds/agentprofiles.tars.io.yaml`, `internal/store`, `internal/store/postgres` |
| B | Single distroless Brain image; `tars-brain-runner` selects harness at runtime and fetches credential + session bundle on claim. | `internal/harness`, `build/session-brain.Dockerfile`, `internal/relay`, `cmd/tars-brain-runner`, `internal/runtime/kube` |
| C | `tars-harness-broker` validates direct credentials, runs 2-step headless OAuth for `claude` and `agy`, and probes ACP models. | `cmd/tars-harness-broker`, `internal/broker`, `build/harness-broker.Dockerfile` |
| D | Orchestrator serves `/v1/harnesses*`, persists harness credentials, refreshes models, validates session `harness`/`model`, wires ACP model selection. | `internal/harnesscreds`, `internal/httpapi`, `internal/engine`, `internal/acplink`, `internal/controlmcp` |
| E | Helm chart, `deploy/` manifests, CI workflows, and conformance tests updated for the new architecture. | `charts/tars/`, `deploy/`, `.github/workflows/containers.yml`, `test/conformance/` |

Phases B and C are independent after Phase A.

## Phase A: Contract, CRD & Data Model

**Build**

- Run `make generate` (requires Go 1.26 or Docker) to regenerate `pkg/api/types_gen.go` from the updated `docs/api/openapi.yaml` and confirm `pkg/api` + `hack/typegen` tests pass.
- Apply the **intentional breaking v1 contract updates** (no compatibility shims):
  - `CapabilitiesResponse.capabilities.harnesses` is required (update `internal/apischema/apischema_test.go`, `pkg/api/types_test.go`, `test/conformance/discovery.go`).
  - `Session.harness` is required and `Session.model` is nullable (update `internal/store`, `internal/engine`, `internal/httpapi`, `pkg/api/types_test.go`).
  - `Profile` adds optional `allowedHarnesses` and `defaults`; `Profile.capabilities.identity.type` reports the profile role rather than a harness name.
- Update `pkg/apis/tars/v1alpha1/types.go` and `deploy/crds/agentprofiles.tars.io.yaml` to decouple `AgentProfile` from the Brain:
  - Remove `spec.brain` (`harness`, `image`, `auth`, `model`, `sessionMeta`) outright (no legacy `spec.brain` shim) and replace with harness-agnostic `policy`, `policyFrom`, `skills`, `capabilities` (`workspaceRead`, `webTools`, `slashCommands`), and optional `defaults` / `allowedHarnesses`.
  - Keep `hands`, `sandbox` (`warmPool`, `hibernate`, `liveViews`), `outputSchema`, `orchestration`, `limits`.
- Update `internal/store` (`Session.Harness`, `Session.Model`, `HarnessRecord` and store methods for `harness_catalog`).
- Add a `goose` migration in `internal/store/postgres` creating `harness_catalog` and adding nullable `harness` and `model` columns on `sessions`.

**Done when** `go test -race ./pkg/... ./internal/store/... ./hack/typegen` passes (with `TEST_DATABASE_URL` covering the new migration) and CRD validation tests accept harness-agnostic profiles.

## Phase B: Unified Brain & On-Claim Bootstrap

**Build**

- Add `internal/harness` adapter registry describing `claude` and `agy` (binary invocation, credential staging, session-state subdirectory for hibernation symlink, capabilities/policy mapping).
- Merge `build/session-brain.Dockerfile` and `build/agy-brain.Dockerfile` into a single unified distroless `session-brain` image shipping `tars-brain-runner`, `claude-agent-acp` + `claude`, and `agy` + `/app/settings.json`. Retire `agy-brain.Dockerfile` and the `seed-home` init container.
- Extend `relay.Start` (`internal/relay/frame.go`) with `Harness` and `Model`.
- Add `/internal/harness-credential` and `/internal/session-bundle` on the orchestrator's internal port (`:8081`, `internal/runtime/kube`), authenticated with the Brain's pod-bound `tars-attach` token and issued once per pod UID (mirroring `/internal/workspace-token`).
- Update `cmd/tars-brain-runner` / `internal/relay/runner.go` to fetch the credential and session bundle on claim, stage the selected harness's home (keeping `agy >= 1.5.30`, bundle sanitization, `mcp/` `0500`, and `--settings`), symlink `.claude/projects` or `.gemini/antigravity-cli/conversations` into `/var/lib/tars/state` when persistence is enabled, and exec the harness with only its own credential in env/home.

**Done when** one `session-brain` image boots warm without credentials and, in tests with both `fake`/`claude` and `agy` adapters, claims a session, fetches only the chosen harness's credential and session bundle once per pod UID, stages the hibernation symlink, and rejects second fetches from the same pod UID.

## Phase C: `tars-harness-broker` Sub-microservice

**Build**

- Add `internal/broker` implementing:
  - Direct credential validation (`ANTHROPIC_API_KEY`, `CLAUDE_CODE_OAUTH_TOKEN`, `GEMINI_API_KEY`).
  - Headless 2-step OAuth manager (isolated `0700` temp home dir per `loginId`, bounded TTL with reaper, sanitized credential packing on completion, cleanup on completion/expiry).
  - Ephemeral ACP model probe (`initialize` → `session/new` in empty temp dir, `tools: []`, no MCP servers; parses `models.availableModels` + `currentModelId` and/or `configOptions` with `category: "model"`, kills process group immediately).
- Add `cmd/tars-harness-broker` serving `/internal/validate`, `/internal/login/start`, `/internal/login/{loginId}/complete`, `/internal/models`, and `/healthz` with shared bearer-token authentication and `Cache-Control: no-store`.
- Add `build/harness-broker.Dockerfile` (`gcr.io/distroless/cc-debian13:nonroot`, shipping `tars-harness-broker`, `claude-agent-acp` + `claude`, and `agy`).

**Done when** unit and integration tests against the fake harness and recorded ACP fixtures verify direct validation, 2-step OAuth completion and expiry cleanup, and dynamic model extraction.

## Phase D: Orchestrator `/v1/harnesses`, Dynamic Models & ACP Model Wiring

**Build**

- Add `internal/harnesscreds` storing per-harness credentials in Kubernetes Secrets (`tars-harness-cred-<harness>` in `agent-orchestrator`), with an in-memory implementation for local/dev mode.
- Add `internal/httpapi` handlers for:
  - `GET /v1/harnesses`
  - `POST /v1/harnesses/{harness}/login`
  - `POST /v1/harnesses/{harness}/login/{loginId}/complete`
  - `DELETE /v1/harnesses/{harness}/auth`
  - `POST /v1/harnesses/{harness}/models/refresh`
  gated by `capabilities.harnesses` (`501 CAPABILITY_UNSUPPORTED` when disabled).
- Wire leader-elected periodic model catalog refresh and post-login refresh into `internal/app`.
- Update `internal/engine` to resolve and validate `SessionOptions.harness` and `SessionOptions.model` (falling back to profile/backend defaults when omitted; `422 HARNESS_NOT_AUTHENTICATED` when unauthenticated; `422 INVALID_INPUT` for unknown harness or unknown model for that harness) and persist them on `store.Session`.
- Update `internal/acplink` to apply harness-agnostic policy/capabilities via per-harness `_meta` and send the chosen model via `session/set_model` / `session/set_config_option` (or harness `_meta`).
- Add optional `harness` and `model` to `spawn_session` in `internal/controlmcp` (inheriting from parent when omitted).

**Done when** multi-replica PostgreSQL tests prove login → Secret persistence → catalog refresh → all replicas list the same models → session creation validates `harness`/`model` → ACP setup applies the chosen model.

## Phase E: Helm Chart, Manifests, CI & Conformance

**Build**

- Update `charts/tars/`:
  - Unified `session-brain` image; remove `agyBrain`, `seed-home` init container, and `sandboxes.brainCredentials` Secret in `agent-sandboxes`.
  - Add `tars-harness-broker` Deployment, Service, internal auth Secret, and NetworkPolicy (ingress from orchestrator only; egress DNS + `world:443`).
  - Add RBAC granting `tars-orchestrator` read/write on `tars-harness-cred-*` Secrets in the release namespace only.
  - Update default `SandboxTemplate`/`SandboxWarmPool` templates (neutral `/var/lib/tars/state` PVC for hibernating pools) and harness-agnostic `AgentProfile`s shared across pools.
- Update `deploy/` kustomizations and `.github/workflows/containers.yml` to build `session-brain` and `harness-broker` (retiring `agy-brain`).
- Extend `test/conformance/` with `harnesses` capability discovery, login/logout/refresh flows, and `harness`/`model` session validation.

**Done when** `helm lint --strict`, `helm template`, CI image builds, and conformance tests pass, followed by live cluster verification against real `claude` and `agy` credentials.
