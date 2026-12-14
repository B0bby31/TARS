# TARS

> *Honesty: 90%. Humor: 75%. Root access: 0%.*

**TARS** is a zero-trust, Kubernetes-native orchestration platform for running autonomous AI coding and operations agents at scale. It evolves the v1 proof of concept (`k8s-sandbox-antigravity-orchestration`) into a pure-Go, harness-agnostic, multi-agent platform while preserving strict credential and execution isolation.

## Architecture at a Glance

TARS splits reasoning (**Brain**) from untrusted execution (**Hands**) across separate Kubernetes namespaces (`agent-orchestrator` and `agent-sandboxes`):

- **`tars-orchestrator`** (`cmd/tars-orchestrator`): Control-plane HTTP/MCP server and Kubernetes `Job` / `SandboxClaim` reconciler (`gcr.io/distroless/static-debian13:nonroot`).
- **`tars-brain-runner`** (`cmd/tars-brain-runner`): Shell-less distroless Brain entrypoint (`gcr.io/distroless/cc-debian13:nonroot`) running `agy` behind a uniform `/task-cfg` Brain Contract.
- **`tars-hands`** (`cmd/tars-hands`): Hardened non-root execution sandbox exposing workspace-confined Streamable HTTP MCP tools alongside `git`, `gh`, `kubectl`, `helm`, `jq`, and `ripgrep`.

See [docs/architecture.md](docs/architecture.md) and [docs/TARS_V2_PLAN.md](docs/TARS_V2_PLAN.md) for the complete architecture and roadmap.

## Repository Layout

```text
.
├── .github/workflows/       # Go test/lint, multi-arch GHCR builds, skill-pack validation
├── build/                   # Container Dockerfiles & Brain settings (repo-root build context)
├── cmd/                     # Pure-Go binaries: tars-orchestrator, tars-brain-runner, tars-hands
├── deploy/                  # CRDs, starter profiles, namespaces, limits, Cilium policies, HelmRelease
├── docs/                    # Architecture overview and v2 implementation plan
├── internal/                # Orchestrator, PostgreSQL store, Hands, and MCP server internals
├── pkg/                     # Shared CRD (pkg/apis/tars/v1alpha1) & Brain Contract (pkg/contract) types
└── skills/                  # Local policies/skills and pinned external pack config (packs.yaml)
```

## Local Development & Container Builds

### Run Go Tests

Requires Go `1.26+`:

```bash
go vet ./...
go test -race -v ./...
```

### Build Container Images

All Dockerfiles expect the repository root as the build context:

```bash
docker build -f build/orchestrator.Dockerfile -t ghcr.io/b0bby31/tars/tars-orchestrator:latest .
docker build -f build/agy-brain.Dockerfile -t ghcr.io/b0bby31/tars/agy-brain:latest .
docker build -f build/tars-hands.Dockerfile -t ghcr.io/b0bby31/tars/tars-hands:latest .
```

## HTTP API

Unauthenticated health & observability routes (restrict via `CiliumNetworkPolicy` to probes / Prometheus):

- `GET /healthz` — Liveness probe (`200 {"status":"ok"}`).
- `GET /readyz` — Readiness probe (`200 {"status":"ready"}` when the policy file exists, PostgreSQL is reachable and the `AgentProfile` cache has synced; `503` otherwise).
- `GET /metrics` — Prometheus metrics (`tars_tasks_total`, `tars_task_duration_seconds`, `tars_active_brain_jobs`, `tars_active_hands_claims`, `tars_hands_claim_duration_seconds`, `tars_child_tasks_spawned_total`, `tars_reconciler_errors_total`).

Bearer-authenticated task routes (`Authorization: Bearer <TARS_API_TOKEN>`):

- `POST /v1/tasks` — Enqueue an async task for an `AgentProfile` (`"profile"`, default `default`) and return `202 Accepted` with `task_id` and `Queued` status. Unknown or not-yet-runnable profiles return `422`.
- `GET /v1/profiles` — List the loaded `AgentProfile`s with their Hands settings, `output_schema`, and whether they are runnable (with `problems` / `warnings`).
- `GET /v1/tasks/{task_id}` — Fetch current task status, metadata, and `result_json`.
- `GET /v1/tasks/{task_id}/tree` — Fetch a task and its spawned child task tree.
- `GET /v1/tasks/{task_id}/logs` — Snapshot logs (`?tail=N`) or live SSE stream (`?follow=true`).
- `POST /v1/tasks/{task_id}/cancel` — Cancel a task (and any children) and tear down Brain + Hands resources.

Stateless Streamable HTTP MCP route (`POST/GET/DELETE /mcp`):

- Accepts either `TARS_API_TOKEN` (admin) or an active per-parent scoped HMAC Bearer token minted automatically for `orchestrator` (`depth=0`) tasks.
- Scoped parent tokens are delivered in an ephemeral Job-owned Kubernetes `Secret` (`task-mcp-token-<task_id>`, mounted read-only on `seed-home` only—never stored in `task-cfg` ConfigMaps), and rotating `TARS_API_TOKEN` invalidates all currently active parent tokens.
- Tools: `list_profiles`, `spawn_task`, `get_task`, `wait_for_tasks`, `get_task_logs`, `cancel_task` — enforcing `depth <= 1`, `allowedChildProfiles`, `maxChildren` (a per-parent lifetime budget excluding children that failed before running, capped at `2 * maxChildren` total spawn attempts), and cross-parent isolation in code.
- Concurrency limits are partitioned between worker/child tasks (`MAX_CONCURRENT_TASKS`, default `4`, covering both Hands-backed and Hands-free worker/child tasks) and `depth=0` Meta-Orchestrator parents (`MAX_CONCURRENT_ORCHESTRATORS`, default `2`) so queued/running parents never starve child tasks.

## Agent Profiles

Tasks run with an `AgentProfile` (`tars.io/v1alpha1`) from the orchestrator namespace. Profiles and `SkillPack`s are watched live, so `kubectl apply` makes a new or edited profile runnable without restarting `tars-orchestrator`; each task keeps a snapshot of the profile and `SkillPack` sources it was submitted with. Without a CR named `default`, the `default` profile is built from the orchestrator's environment configuration. See `deploy/profiles/default-profiles.yaml` for starter profiles, `local-policies`, and `core-workflows`.

Profiles can mount skills, rules (`rules/*.md`), and policies (`spec.policyFrom`) from `SkillPack` CRs (`spec.source.oci` ImageVolume or `spec.source.configMapRef`). `tars-orchestrator` mounts declared packs read-only onto the `seed-home` initContainer only, and `tars-brain-runner seed-home` copies only the declared skills, rules, and policy into `~/.gemini/` before the `agy` container starts. Note that `spec.policyFrom` omits `POLICY.md`/`GEMINI.md` from `/task-cfg`, so it requires a Milestone 3+ `agy-brain` image (`tars-brain-runner` with `skills.json` support); keep `tars-orchestrator` and `agy-brain` versions aligned when enabling `policyFrom`. Use `skills/packs.yaml` and `.github/workflows/sync-skill-packs.yml` (backed by `cmd/tars-skillpack`) to validate and build immutable OCI SkillPack artifacts from `skills/local/` and SHA-pinned upstream sources.

Read-only profiles (`hands.readOnly: true`) are enforced on both sides: the Brain gets a read-only tool allowlist via `capabilities.json`, the Hands template must set `HANDS_READ_ONLY=true` (which removes `write_file`, `edit_file` and `run_command`), and the orchestrator refuses to start the Brain if the claimed sandbox is not read-only. Profiles with an `outputSchema` only succeed when the Brain's JSON result validates against it.

`tars-hands` also honors `PROTECTED_PATHS` (comma-separated globs, e.g. `.github/workflows/**`): `write_file` and `edit_file` refuse matching paths, and `.git` directories are always protected at any depth (including submodules). A pattern without a `/` (such as `*.pem`) matches at any depth; `.`/`..` segments are rejected. `run_command` is not restricted by it, so keep branch protection as the real boundary on writable templates.

## Roadmap Status

- **Repo Restructure (Complete):** Single Go module (`github.com/b0bby31/tars`), `tars-brain-runner` migrated, v2 scaffolds, CRDs, starter manifests, and CI workflows in place.
- **Milestone 0 (Complete):** Pure-Go `tars-orchestrator` (`agent-sandbox` Go SDK + `client-go`, `batch/v1` Brain `Job`s with `ownerReferences` on `task-cfg-<id>`) and `tars-hands` (`go-sdk/mcp` stateless Streamable HTTP); `legacy/` Python services retired.
- **Milestone 1 (Complete):** PostgreSQL (`pgx/v5` + embedded `goose` migrations) async `202 Accepted` task engine, reconciler loop & Job informer, Bearer auth, SSE `/logs`, `/cancel`, and Prometheus `/metrics`.
- **Milestone 2 (Complete):** Dynamic CRD informer (`AgentProfile` / `SkillPack`) with `GET /v1/profiles`, per-task profile snapshots, Brain Contract (`capabilities.json` → agy settings, `output_schema.json` → `--json-schema` with validated `result_json`), and `HANDS_READ_ONLY` / `PROTECTED_PATHS` guardrails in `tars-hands`, with read-only Hands verified by the orchestrator before the Brain starts.
- **Milestone 3 (Complete):** Pluggable `SkillPack` mounts (`oci` ImageVolume and `configMapRef`), per-task `skill_packs` snapshots (migration `00003`), selective skill/rule/policy (`policyFrom`) seeding in `tars-brain-runner seed-home`, starter local policies/skills in `skills/local/` + `deploy/profiles/default-profiles.yaml`, and pure-Go OCI SkillPack validator/stager (`cmd/tars-skillpack`, `skills/packs.yaml`, `.github/workflows/sync-skill-packs.yml`).
- **Milestone 4 (Complete):** Stateless Streamable HTTP `/mcp` server on `tars-orchestrator` (`list_profiles`, `spawn_task`, `get_task`, `wait_for_tasks`, `get_task_logs`, `cancel_task`), `GET /v1/tasks/{task_id}/tree`, `hands.provider: none` (`role=orchestrator, depth=0`) with per-parent scoped HMAC Bearer tokens, `depth <= 1` / `allowedChildProfiles` / `maxChildren` guardrails, partitioned concurrency, and parent-to-child cascade cancellation.
- **Milestone 5 (Next):** Multi-repo warm/cold pools, extra Brain harnesses, and event/cron triggers.

## License

Licensed under the [GNU Affero General Public License v3.0](LICENSE).
