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

## HTTP API (Milestone 1)

Unauthenticated health & observability routes (restrict via `CiliumNetworkPolicy` to probes / Prometheus):

- `GET /healthz` — Liveness probe (`200 {"status":"ok"}`).
- `GET /readyz` — Readiness probe (`200 {"status":"ready"}` when policy file exists and PostgreSQL is reachable; `503` otherwise).
- `GET /metrics` — Prometheus metrics (`tars_tasks_total`, `tars_task_duration_seconds`, `tars_active_brain_jobs`, `tars_active_hands_claims`, `tars_hands_claim_duration_seconds`, `tars_reconciler_errors_total`).

Bearer-authenticated task routes (`Authorization: Bearer <TARS_API_TOKEN>`):

- `POST /v1/tasks` — Enqueue an async task and return `202 Accepted` with `task_id` and `Queued` status.
- `GET /v1/tasks/{task_id}` — Fetch current task status, metadata, and `result_json`.
- `GET /v1/tasks/{task_id}/logs` — Snapshot logs (`?tail=N`) or live SSE stream (`?follow=true`).
- `POST /v1/tasks/{task_id}/cancel` — Cancel a task (and any children) and tear down Brain + Hands resources.

## Roadmap Status

- **Repo Restructure (Complete):** Single Go module (`github.com/b0bby31/tars`), `tars-brain-runner` migrated, v2 scaffolds, CRDs, starter manifests, and CI workflows in place.
- **Milestone 0 (Complete):** Pure-Go `tars-orchestrator` (`agent-sandbox` Go SDK + `client-go`, `batch/v1` Brain `Job`s with `ownerReferences` on `task-cfg-<id>`) and `tars-hands` (`go-sdk/mcp` stateless Streamable HTTP); `legacy/` Python services retired.
- **Milestone 1 (Complete):** PostgreSQL (`pgx/v5` + embedded `goose` migrations) async `202 Accepted` task engine, reconciler loop & Job informer, Bearer auth, SSE `/logs`, `/cancel`, and Prometheus `/metrics`.
- **Milestone 2 (Next):** Dynamic CRD informer (`AgentProfile` / `SkillPack`), Brain Contract enforcement (`capabilities.json`, `output_schema.json`), and `HANDS_READ_ONLY` / `PROTECTED_PATHS` in `tars-hands`.
- **Milestones 3–5:** OCI `SkillPack` integration, `/mcp` Meta-Orchestrator, and multi-repo warm/cold pools.

## License

Licensed under the [GNU Affero General Public License v3.0](LICENSE).
