# TARS Architecture Overview

**TARS** is a zero-trust, Kubernetes-native orchestration platform for autonomous AI coding and operations agents. It separates credentialed reasoning (**Brain**) from untrusted repository execution (**Hands**) across isolated Kubernetes namespaces connected exclusively over Streamable HTTP MCP via `sandbox-router`.

For the full v2 design specification and phased roadmap, see [TARS_V2_PLAN.md](./TARS_V2_PLAN.md).

## Core Components

1. **`tars-orchestrator` (`cmd/tars-orchestrator/`, `internal/orchestrator/`, `internal/store/`):**
   - Stateless Go control-plane service running in `agent-orchestrator` (`gcr.io/distroless/static-debian13:nonroot`).
   - Watches namespaced `tars.io/v1alpha1` `AgentProfile` and `SkillPack` CRDs, claims isolated Hands sandboxes via `agent-sandbox`, launches `batch/v1` Brain `Job`s with per-task `/task-cfg` `ConfigMap`s, and exposes HTTP (`/v1/*`) and MCP (`/mcp`) APIs backed by PostgreSQL.
2. **`tars-brain-runner` (`cmd/tars-brain-runner/`, `build/agy-brain.Dockerfile`):**
   - Rootless distroless Brain entrypoint (`gcr.io/distroless/cc-debian13:nonroot`) packaging `agy` with no shell, Python, or Node.js.
   - Implements the harness-neutral Brain Contract (`/task-cfg/capabilities.json`, `mcp_config.json`, `POLICY.md`, `skills.json`, and optional `output_schema.json`), seeds `$HOME` from `agy-oauth-bundle` (`seed-home`), executes headless turns (`run`), and supports interactive OAuth Secret bootstrapping (`auth`).
3. **`tars-hands` (`cmd/tars-hands/`, `internal/hands/`, `build/tars-hands.Dockerfile`):**
   - Hardened non-root execution sandbox (`UID/GID 1000`, `readOnlyRootFilesystem: true`) running a static Go Streamable HTTP MCP server alongside `git`, `gh`, `kubectl`, `helm`, `jq`, and `ripgrep`.
   - Enforces workspace confinement, `HANDS_READ_ONLY`, and `PROTECTED_PATHS` deterministically inside the execution boundary.

## Trust Boundaries

| Plane | Namespace | Credentials | Network Access |
| --- | --- | --- | --- |
| **Control Plane** (`tars-orchestrator`) | `agent-orchestrator` | `TARS_API_TOKEN`, K8s RBAC, PostgreSQL | `kube-apiserver`, PostgreSQL (`5432`), `kube-dns` |
| **Worker Brain** (`role=brain, depth=1`) | `agent-orchestrator` | Model OAuth / API key only | `sandbox-router` (`8080`), `kube-dns`, `world:443` |
| **Meta-Orchestrator Brain** (`role=orchestrator, depth=0`) | `agent-orchestrator` | Model OAuth / API key + scoped `/mcp` token | `tars-orchestrator` (`8080`), `kube-dns`, `world:443` |
| **Execution Plane** (`role=hands`) | `agent-sandboxes` | Single-repo fine-grained `GH_TOKEN` (no K8s token, no LLM creds) | Ingress from `sandbox-router:8000` only; egress to `kube-dns` and `world:443` |

## Shared Contracts & CRDs

- **`pkg/apis/tars/v1alpha1/`**: Go structs for `AgentProfile` and `SkillPack` (`deploy/crds/`).
- **`pkg/contract/`**: Shared Brain Contract structures (`capabilities.json`, `mcp_config.json`, `skills.json`) produced by `tars-orchestrator` and consumed by Brain runners.
