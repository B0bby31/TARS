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

## Roadmap Status

- **Repo Restructure (Complete):** Single Go module (`github.com/b0bby31/tars`), `tars-brain-runner` migrated, v2 scaffolds, CRDs, starter manifests, and CI workflows in place.
- **Milestone 0 (Complete):** Pure-Go `tars-orchestrator` (`agent-sandbox` Go SDK + `client-go`, `batch/v1` Brain `Job`s with `ownerReferences` on `task-cfg-<id>`) and `tars-hands` (`go-sdk/mcp` stateless Streamable HTTP); `legacy/` Python services retired.
- **Milestone 1 (Next):** PostgreSQL (`pgx/v5` + embedded `goose` migrations) async `202 Accepted` task engine, Bearer auth, SSE `/logs`, `/cancel`, reconciler loop, and Prometheus `/metrics`.
- **Milestones 2–5:** Dynamic CRD informer & Brain Contract enforcement, OCI `SkillPack` integration, `/mcp` Meta-Orchestrator, and multi-repo warm/cold pools.

## License

Licensed under the [GNU Affero General Public License v3.0](LICENSE).
