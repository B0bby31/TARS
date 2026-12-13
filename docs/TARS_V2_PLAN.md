# TARS — v2 Architecture & Implementation Plan

> *Honesty: 90%. Humor: 75%. Root access: 0%.*

**TARS** is a zero-trust, Kubernetes-native orchestration platform for running autonomous AI coding and operations agents at scale. It evolves the v1 proof of concept (`k8s-sandbox-antigravity-orchestration`) from a single-workflow Antigravity CLI (`agy`) dispatcher into a general, harness-agnostic, multi-agent platform while preserving strict credential and execution isolation.

---

## 1. Vision, Goals & Non-Goals

### Core Principle: Never Mix Credentials With Untrusted Execution

The v1 PoC proved the split **Brain / Hands** model across isolated Kubernetes namespaces (`agent-orchestrator` and `agent-sandboxes`) connected exclusively over Streamable HTTP MCP via `sandbox-router`. TARS v2 generalizes every layer around that boundary without relaxing it.

### Goals

- **Pure-Go Single-Module Stack:** Unify `tars-orchestrator`, `tars-brain-runner`, and `tars-hands` in one Go module sharing compile-time CRD (`pkg/apis/tars/v1alpha1`) and Brain Contract (`pkg/contract`) structs—using `sigs.k8s.io/agent-sandbox/clients/go/sandbox`, `k8s.io/client-go` informers, `github.com/modelcontextprotocol/go-sdk/mcp` (`StreamableHTTPHandler`), `jackc/pgx/v5` + embedded SQL migrations (`//go:embed` + `goose`), `log/slog`, and `prometheus/client_golang`, compiled into static `CGO_ENABLED=0` distroless binaries (`gcr.io/distroless/static-debian13:nonroot` for the orchestrator).
- **Namespaced Configuration CRDs (`tars.io/v1alpha1`):** Model `AgentProfile` and `SkillPack` as lightweight, namespaced Kubernetes CRDs in `agent-orchestrator` so any Flux Kustomization or external repo can plug in new personas and skill packs with OpenAPI schema validation on `apply` and zero `ClusterRole` permissions.
- **Native Kubernetes `batch/v1` `Job`s for Brain:** Replace `Sandbox` CRs in `agent-orchestrator` with `Job`s for simpler RBAC, native TTL/deadline enforcement, and automatic `ownerReferences` garbage collection.
- **Harness-Neutral Brain Contract:** Run `agy` (`agy-brain`) first behind a uniform `/task-cfg/capabilities.json` + `/task-cfg/mcp_config.json` + `/task-cfg/POLICY.md` contract so Claude Code, Codex, OpenCode, or deterministic verifier runners can plug in later without orchestrator code changes.
- **Pluggable Skill, Persona & Guardrail Packs:** Mount synced, pinned external or local skill/rule packs (`oci` ImageVolume or `configMapRef`) into Brain pods without adding Node.js or shells to Brain, and enforce deterministic guardrails inside `tars-hands` MCP middleware.
- **Stateless PostgreSQL-Backed Async Engine:** Move from synchronous `POST /tasks` to `202 Accepted` async tasks backed by Kubernetes `Job`s and an in-cluster PostgreSQL (e.g., CloudNativePG) store for task history, structured JSONB results, parent-child trees, snapshot/SSE logs, Bearer auth, and Prometheus `/metrics`.
- **Meta-Orchestration Agent:** Expose `tars-orchestrator` itself as a Streamable HTTP MCP server (`/mcp`) so an `orchestrator` Brain `Job` can plan, spawn parallel worker agents, coordinate waves via `wait_for_tasks`, review PRs, and synthesize results under hard code-enforced guardrails.

### Non-Goals (for v2)

- **No shells, Python, or Node.js inside Brain containers:** Brain remains distroless and shell-less (`readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, all local/web tools hard-denied).
- **No direct Kubernetes API or OAuth access inside Hands:** Hands pods always run with `automountServiceAccountToken: false` and zero model credentials.
- **No Execution CRDs (`TarsTask`) or custom Go Operator in v2:** `AgentProfile` and `SkillPack` are read-only Configuration CRDs watched directly by `tars-orchestrator` via `k8s.io/client-go` dynamic informers (`DynamicSharedInformerFactory`); live task execution stays in `tars-orchestrator` + `batch/v1` `Job`s + PostgreSQL (avoiding etcd log bloat and a second controller layer).
- **No arbitrary container/command execution from agent callers:** Callers (including the Meta-Orchestrator agent) may only select pre-registered `AgentProfile` CR names.

---

## 2. Architecture Overview

```mermaid
flowchart LR
    Human["Human CLI / Local agy"] -->|"HTTPS / Port-Forward (Bearer Token)"| API["tars-orchestrator (HTTP + MCP)"]
    MetaBrain["Meta-Orchestrator Job (depth=0, profile: orchestrator)"] -->|"Streamable HTTP /mcp (Scoped Token)"| API
    Prom["Prometheus (monitoring)"] -->|"GET /metrics"| API

    subgraph ControlNS["Namespace: agent-orchestrator (Control Plane, PSA restricted)"]
        CRDs["Config CRDs: AgentProfile & SkillPack"] -.->|"Watch (client-go Informer)"| API
        API --> PG[("PostgreSQL / CNPG (Task Tree, JSONB, Logs)")]
        API -->|"Creates Job + task-cfg ConfigMap"| WorkerBrain["Worker Brain Job (depth=1)"]
        API -->|"Creates Job + task-cfg ConfigMap"| MetaBrain
        OAuth["Secret: agy-oauth-bundle"] -.->|"seed-home"| WorkerBrain
        OAuth -.->|"seed-home"| MetaBrain
        Skills["SkillPack (OCI ImageVolume / ConfigMap)"] -.->|"RO Mount"| WorkerBrain
        Skills -.->|"RO Mount"| MetaBrain
    end

    subgraph RouterNS["Namespace: agent-sandbox-system"]
        Router["sandbox-router-svc:8080"]
    end

    subgraph ExecNS["Namespace: agent-sandboxes (Execution Plane, PSA restricted)"]
        API -->|"SandboxClaim (agent-sandbox Go SDK)"| Pool["SandboxWarmPool (tars-hands)"]
        Router -->|"X-Sandbox-ID + Port 8000"| Hands["Hands Pod (Go MCP Server + Repo)"]
        GH["Secret: repo-scoped GH_TOKEN"] -.-> Hands
    end

    WorkerBrain -->|"Streamable HTTP /mcp"| Router
    Hands -->|"git push / gh pr create"| GitHub["GitHub (Protected main + PRs)"]
```

### Trust Boundaries

1. **`agent-orchestrator` (`control-plane`):** Holds model OAuth/API secrets, `TARS_API_TOKEN`, and orchestrator Kubernetes RBAC (`batch/jobs`, `configmaps`, `pods`, `pods/log`, and read/watch on `agentprofiles`/`skillpacks` in `agent-orchestrator`; `sandboxclaims` and read-only `sandboxes` in `agent-sandboxes`). `tars-orchestrator` needs zero egress to `sandbox-router` or the public internet—only `kube-apiserver`, PostgreSQL (`5432`), and `kube-dns`.
2. **Brain `Job`s (`role=brain`):** Run with `automountServiceAccountToken: false` and cannot reach `kube-apiserver` or execute local shell/file/web tools. Worker Brains (`depth=1`) can only reach `sandbox-router-svc:8080`, `kube-dns`, and `world:443` (LLM APIs); the Meta-Orchestrator Brain (`depth=0`) can only reach `tars-orchestrator:8080/mcp`, `kube-dns`, and `world:443`.
3. **`agent-sandboxes` (`execution`):** Run with `automountServiceAccountToken: false`, zero access to `agent-orchestrator`, `kube-apiserver`, or RFC1918 cluster CIDRs, accept ingress only from `sandbox-router` on `8000/TCP`, and hold only a single-repo fine-grained GitHub PAT (`GH_TOKEN`) against a branch-protected `main`.

---

## 3. Core Building Blocks

### 3.1 Configuration CRDs (`tars.io/v1alpha1` `AgentProfile` & `SkillPack`)

Both CRDs are **Namespaced** in `agent-orchestrator`, keeping orchestrator RBAC strictly namespace-scoped (no `ClusterRole` needed). Kubernetes validates CR manifests via OpenAPI schemas at `kubectl apply` / Flux reconciliation time, and `tars-orchestrator` caches and watches them live with `k8s.io/client-go` dynamic informers (`DynamicSharedInformerFactory`)—zero orchestrator restarts or monolithic YAML merge conflicts.

#### `SkillPack` Examples (`oci` ImageVolume & `configMapRef`)

```yaml
apiVersion: tars.io/v1alpha1
kind: SkillPack
metadata:
  name: core-workflows
  namespace: agent-orchestrator
spec:
  description: "Immutable OCI skill and policy pack synced from pinned upstream sources."
  source:
    oci:
      reference: ghcr.io/b0bby31/tars-skill-pack-core:sha-1a2b3c4
      pullPolicy: IfNotPresent
---
apiVersion: tars.io/v1alpha1
kind: SkillPack
metadata:
  name: local-policies
  namespace: agent-orchestrator
spec:
  description: "Small local skills and persona policies managed via ConfigMap."
  source:
    configMapRef:
      name: tars-local-skills
```

#### `AgentProfile` Examples

```yaml
apiVersion: tars.io/v1alpha1
kind: AgentProfile
metadata:
  name: k8s-gitops
  namespace: agent-orchestrator
spec:
  description: "Implement Kubernetes/GitOps changes and open a Pull Request."
  brain:
    harness: agy
    image: ghcr.io/b0bby31/tars/agy-brain:latest
    auth:
      secretMount:
        secretName: agy-oauth-bundle
    effort: high
    skills:
      - skillPackRef: core-workflows
        path: skills/verification-loop
  policy: |
    # Subagent Brain Execution Policy
    - Perform all repository inspection, edits, dry-run validation, git operations,
      and PR creation exclusively through the connected `sandbox` MCP tools.
  hands:
    provider: agent-sandbox
    warmpool: agy-cluster-dev-pool
    namespace: agent-sandboxes
    workspaceDir: /workspace/repo
    readOnly: false
    allowedTools:
      - "mcp(sandbox/*)"
  promptTemplate: |
    Using ONLY the 'sandbox' MCP tools on {{workspace_dir}}:
    1) pull latest main, 2) create branch {{branch_prefix}}/{{task_id}},
    3) implement: {{prompt}}, 4) validate manifests offline,
    5) commit, push, and open a Pull Request with `gh pr create`.
---
apiVersion: tars.io/v1alpha1
kind: AgentProfile
metadata:
  name: security-reviewer
  namespace: agent-orchestrator
spec:
  description: "Read-only security and manifest audit of a branch or PR."
  brain:
    harness: agy
    image: ghcr.io/b0bby31/tars/agy-brain:latest
    auth:
      secretMount:
        secretName: agy-oauth-bundle
    skills:
      - skillPackRef: core-workflows
        path: skills/security-review
  policyFrom:
    skillPackRef: local-policies
    path: policies/security-reviewer.md
  hands:
    provider: agent-sandbox
    warmpool: agy-cluster-dev-pool-ro
    namespace: agent-sandboxes
    workspaceDir: /workspace/repo
    readOnly: true
    allowedTools:
      - "mcp(sandbox/read_file)"
      - "mcp(sandbox/list_files)"
      - "mcp(sandbox/search_files)"
  outputSchema:
    type: object
    required: [risk_level, approved, findings]
    properties:
      risk_level: { type: string, enum: [low, medium, high, critical] }
      approved: { type: boolean }
      findings:
        type: array
        items:
          type: object
          required: [severity, file, summary]
          properties:
            severity: { type: string }
            file: { type: string }
            summary: { type: string }
  promptTemplate: "{{prompt}}"
---
apiVersion: tars.io/v1alpha1
kind: AgentProfile
metadata:
  name: tdd-implementer
  namespace: agent-orchestrator
spec:
  description: "Test-driven feature implementation using pluggable TDD workflow skills."
  brain:
    harness: agy
    image: ghcr.io/b0bby31/tars/agy-brain:latest
    auth:
      secretMount:
        secretName: agy-oauth-bundle
    skills:
      - skillPackRef: core-workflows
        path: skills/tdd-workflow
      - skillPackRef: core-workflows
        path: skills/verification-loop
  policyFrom:
    skillPackRef: local-policies
    path: policies/tdd-implementer.md
  hands:
    provider: agent-sandbox
    warmpool: agy-cluster-dev-pool
    namespace: agent-sandboxes
    workspaceDir: /workspace/repo
    readOnly: false
    allowedTools:
      - "mcp(sandbox/*)"
  promptTemplate: "{{prompt}}"
---
apiVersion: tars.io/v1alpha1
kind: AgentProfile
metadata:
  name: orchestrator
  namespace: agent-orchestrator
spec:
  description: "Meta-orchestrator agent that plans and delegates to child profiles."
  brain:
    harness: agy
    image: ghcr.io/b0bby31/tars/agy-brain:latest
    auth:
      secretMount:
        secretName: agy-oauth-bundle
    skills:
      - skillPackRef: core-workflows
        path: skills/planning
  policyFrom:
    skillPackRef: local-policies
    path: policies/orchestrator.md
  hands:
    provider: none
    allowedTools:
      - "mcp(tars/*)"
  orchestration:
    allowSpawn: true
    maxChildren: 5
    allowedChildProfiles:
      - k8s-gitops
      - tdd-implementer
      - security-reviewer
  promptTemplate: "{{prompt}}"
```

> **Two-sided enforcement:** Tool restrictions are enforced inside Brain (via `capabilities.json` translated to native harness settings) **and** inside Hands (when `hands.readOnly: true`, the Hands server/template rejects `write_file`, `edit_file`, and `run_command` regardless of what a Brain harness sends).

---

### 3.2 Brain as `batch/v1` `Job` & the Harness-Agnostic Brain Contract

Migrating Brain pods from `agents.x-k8s.io` `Sandbox` CRs to standard `batch/v1` `Job`s simplifies the control plane:

| Capability | v1 (`Sandbox` CR) | v2 (`batch/v1` `Job`) |
| --- | --- | --- |
| Single-run semantics | `restartPolicy: Never` | `backoffLimit: 0`, `restartPolicy: Never` |
| Hard timeout | Controller `shutdownTime` | Native `activeDeadlineSeconds` |
| Auto-cleanup on crash | Controller `shutdownTime` | Native `ttlSecondsAfterFinished` |
| Ephemeral ConfigMap GC | Manual `finally` cleanup | `ownerReferences` pointing to the `Job` |
| Control-plane RBAC | `agents.x-k8s.io/sandboxes` | `batch/jobs` (`create`, `get`, `list`, `watch`, `delete`) |

#### The Brain Contract

Every Brain container image (`agy-brain` first; `claude-brain`, `codex-brain`, `opencode-brain`, or deterministic verifiers later) implements one uniform contract:

- **Read-Only Config Mount (`/task-cfg`):**
  - `capabilities.json` — Harness-neutral lockdown and tool allowlist generated by `tars-orchestrator` (e.g., `disableLocalTools: true`, `disableWebTools: true`, `disableSlashCommands: true`, `allowedTools: ["mcp(sandbox/*)"]`). Each Brain entrypoint translates `capabilities.json` into its native config (for `agy-brain`, `tars-brain-runner seed-home` writes `~/.gemini/antigravity-cli/settings.json` without unsupported keys like `$schema`).
  - `mcp_config.json` — Streamable HTTP MCP endpoint config (`sandbox` for worker profiles, `tars` with a scoped Bearer token for `orchestrator`).
  - `POLICY.md` — Resolved from `spec.policy` or `spec.policyFrom`.
  - `skills.json` — List of mounted skill paths to activate for this profile.
  - `output_schema.json` *(optional)* — Present when `AgentProfile.spec.outputSchema` is set.
- **Credential Binding (`spec.brain.auth`):**
  - `secretMount`: mounts a Secret (e.g., `agy-oauth-bundle`) read-only at `/oauth-seed` for file/tarball-based OAuth seeding.
  - `secretEnvRef`: injects API-key env vars (e.g., `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`) via `envFrom` / `secretKeyRef` for non-OAuth harnesses.
- **Skill Pack Mounts (`/skill-packs/<pack-name>`):**
  - Mounted read-only from each referenced `SkillPack` (`oci` ImageVolume or `configMap`).
- **Environment Variables:**
  - `TASK_PROMPT` — Rendered prompt for the run.
  - `TASK_TIMEOUT` — Execution timeout (e.g., `900s`), strictly less than `Job.spec.activeDeadlineSeconds`.
  - `BRAIN_MODEL`, `BRAIN_EFFORT`, `BRAIN_OUTPUT_FORMAT` — Optional model/format overrides.
- **Output & Exit Semantics:**
  - Streams logs to `stdout`/`stderr`.
  - When `output_schema.json` is present, `agy-brain` passes `--output-format json --json-schema /task-cfg/output_schema.json` so `tars-orchestrator` extracts and validates structured JSON into `tasks.result_json` (JSONB); otherwise falls back to plain text logs.
  - Exits `0` on success, non-zero on failure.

---

### 3.3 Pluggable Skill, Persona & Guardrail Packs

External agent toolkits and community skill repositories typically provide markdown skills/rules, specialized sub-agent personas, and executable lifecycle hooks (`PreToolUse`, `PostToolUse`). In TARS, these map cleanly across the Brain/Hands boundary without putting Node.js or shells into Brain:

1. **Skills & Rules → `SkillPack` CRs (Brain):**
   - A CI workflow or sync pipeline pins upstream sources declared in `skills/packs.yaml` (preserving upstream license notices), validates/packages selected `skills/*/SKILL.md` and rules into immutable OCI images (`ghcr.io/<user>/tars-skill-pack-<name>:<sha>`).
   - `SkillPack.spec.source` supports Kubernetes `v1.36` **OCI `ImageVolume`** (`oci.reference`) for full multi-file packs and **`configMapRef`** for lightweight local packs.
   - `tars-brain-runner seed-home` reads `/task-cfg/skills.json` and copies **only** the skills declared on the `AgentProfile` into `~/.gemini/config/skills/` (and rules into `~/.gemini/config/rules/`) so context stays lean and progressive disclosure works out of the box.
2. **Specialized Sub-Agent Personas → `AgentProfile` CRs:**
   - External or custom personas (`planner`, `architect`, `code-reviewer`, `security-reviewer`, `tdd-guide`, `build-error-resolver`) become `AgentProfile` CRs using `spec.policy` or `spec.policyFrom`, paired with least-privilege `allowedTools`.
3. **Lifecycle Hooks → Deterministic Guardrails in `tars-hands` (Never in Brain):**
   - Never run Node.js or shell hooks in Brain. Enforce equivalent deterministic checks inside `tars-hands` (a static Go Streamable HTTP MCP binary built on `github.com/modelcontextprotocol/go-sdk/mcp`, replacing Python in the Hands image) or dedicated verifier `AgentProfile`s:
     - `HANDS_READ_ONLY=true` disables `write_file`, `edit_file`, and `run_command` on read-only `SandboxTemplate`s.
     - `PROTECTED_PATHS` glob list rejects `write_file`/`edit_file` to sensitive paths (e.g., `.github/workflows/**`, `.git/**`).
     - Verifier profiles run `go test`, `ruff`, `pytest`, `helm lint`, or `kubectl --dry-run=client` deterministically before PR creation/merge.

---

### 3.4 Hands Execution Plane & Multi-Repo Strategy

- **Pluggable `HandsProvider` interface in `tars-orchestrator`:**
  - `agent-sandbox` (default): claims a pod from `profile.hands.warmpool` using the official Go SDK (`sigs.k8s.io/agent-sandbox/clients/go/sandbox`) and routes MCP via `sandbox-router`.
  - `none`: skips Hands provisioning entirely (used by `orchestrator` and pure-reasoning profiles).
  - Alternative MCP sandboxes (e.g., `ghcr.io/agent-infra/sandbox`): supported per-profile via `mcpPort`, `mcpPath`, and `workspaceDir`.
- **Lean `tars-hands` Runtime Image:** Runs a static Go `tars-hands` MCP server binary (`github.com/modelcontextprotocol/go-sdk/mcp`, stateless Streamable HTTP mode) plus CLI tooling (`git`, `gh`, `kubectl`, `helm`, `jq`, `rg`)—eliminating the Python runtime/venv from the Hands container while keeping `tars-hands` extensible for additional toolchains.
- **Multi-Repo Strategy (Warm vs. Cold Pools + Generic Fallback):**
  - Use **per-repo `SandboxTemplate`s**: `SandboxWarmPool` `replicas >= 1` for frequently used hot repos (repo pre-cloned), and scale-from-zero (`replicas: 0` or direct template claim) for cold repos.
  - Keep one optional **generic toolchain `SandboxTemplate`** (`REPO_URL` unset) for ad-hoc repositories passed at task creation (`repo_url`, `repo_branch`).
- **Per-Template Repo-Scoped Credentials:**
  - Each `SandboxTemplate` mounts its own single-repo fine-grained GitHub PAT Secret (`GH_TOKEN` with `Contents: Read & write` + `Pull requests: Read & write` on that single repo only, paired with branch protection on `main`).
  - Read-only reviewer `SandboxTemplate`s (`HANDS_READ_ONLY=true`) mount either a read-only token or no `GH_TOKEN` at all.
- **Hardened `SandboxTemplate` Baseline (`v1.36` `restricted` PSA):**
  - `automountServiceAccountToken: false`, `runAsNonRoot: true`, `runAsUser/Group/fsGroup: 1000`, `seccompProfile: RuntimeDefault`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`.
  - Bounded `emptyDir` mounts with `sizeLimit` for `/workspace`, `/home/hands`, and `/tmp`, paired with `LimitRange` + `ResourceQuota` sized for `(warmpool replicas + max concurrent tasks + 1)`.
  - Optional `runtimeClassName: gvisor` or `kata` on `SandboxTemplate`s for untrusted third-party repositories.

---

### 3.5 Async Task Engine, PostgreSQL Store, Auth & API / MCP Surface

#### Hybrid State Model (Kubernetes + PostgreSQL)

- **Live Execution Plane:** Kubernetes `batch/v1` `Job`s (Brain) and `SandboxClaim`s (Hands) remain the execution source of truth while a task runs.
- **Stateless Orchestrator + PostgreSQL:** `tars-orchestrator` connects to an existing in-cluster PostgreSQL instance (e.g., CloudNativePG) using `jackc/pgx/v5` with zero PVCs (`readOnlyRootFilesystem: true`), embedded SQL migrations (`//go:embed` + `goose`), and a `tasks` table:
  - `task_id`, `parent_task_id`, `depth`, `profile`, `status` (`Queued | ClaimingHands | Running | Succeeded | Failed | Cancelled | TimedOut`), `prompt`, `repo_url`, `branch_name`, `hands_sandbox_id`, `brain_job_name`, `created_at`, `started_at`, `finished_at`, `result_json` (`JSONB`), `logs_text`.
- **Reconciler Loop:**
  - On startup and periodically, reconciles active DB rows (`Queued`, `ClaimingHands`, `Running`) against live K8s `Job`s and `SandboxClaim`s so orchestrator restarts never orphan running tasks or leak Hands sandboxes.
  - Archives final logs and validated `result_json` to PostgreSQL before `ttlSecondsAfterFinished` cleans up the Brain `Job` and `task-cfg-<id>` `ConfigMap`, enforcing configurable log retention (default `30d`).

#### Authentication

- **Bearer auth required on all `/v1/*` and `/mcp` routes:**
  - **Human / CLI callers:** static or rotated admin token from a Kubernetes Secret (`TARS_API_TOKEN`).
  - **Meta-Orchestrator Brain pods:** ephemeral, per-parent HMAC/random bearer token minted when creating a `depth=0` `orchestrator` task, scoped strictly to that `parent_task_id` and its `allowedChildProfiles`, and revoked immediately when the parent task terminates.
- **`/healthz`, `/readyz`, and `/metrics` remain unauthenticated** (restricted at the network layer via `CiliumNetworkPolicy` to `host` probes and the `monitoring` namespace).

#### HTTP API (`/v1/...`)

- `POST /v1/tasks` — Validate `AgentProfile` CR + inputs, enqueue task, return `202 Accepted` with `task_id` and initial status.
- `GET /v1/tasks/{task_id}` — Return current task state, metadata, and `result_json` (when finished).
- `GET /v1/tasks/{task_id}/logs` — Snapshot logs (`?tail=N`) or live SSE stream (`?follow=true` via `net/http` + `http.Flusher`) from the running Brain pod; serves archived PostgreSQL logs once the `Job` completes or expires.
- `GET /v1/tasks/{task_id}/tree` — Return parent task + all descendant child tasks and statuses.
- `POST /v1/tasks/{task_id}/cancel` — Cancel task (and cascade-cancel children), delete `Job`, and terminate Hands `SandboxClaim`.
- `GET /v1/profiles` — List currently loaded `AgentProfile` CRs (descriptions, harness, hands config, `outputSchema`).
- `GET /healthz`, `GET /readyz`, `GET /metrics` — Liveness, readiness (PostgreSQL reachable + CRD cache synced), and Prometheus metrics.

#### Streamable HTTP MCP Server (`/mcp` on `tars-orchestrator`)

Implemented directly in `tars-orchestrator` via `github.com/modelcontextprotocol/go-sdk/mcp` (`mcp.NewStreamableHTTPHandler` in stateless mode), usable by both the in-cluster Meta-Orchestrator Brain `Job` and an authorized local `agy` client over port-forward/Gateway:

- `list_profiles()` — Discover available `AgentProfile`s allowed for the caller.
- `spawn_task(profile, prompt, branch_prefix?, repo_url?, timeout_seconds?)` — Enqueue a child task under the caller's `parent_task_id`.
- `get_task(task_id)` — Inspect status and `result_json` of a spawned task.
- `wait_for_tasks(task_ids, timeout_seconds?)` — Wait for one or more parallel tasks to reach a terminal state.
- `get_task_logs(task_id, tail_lines?)` — Read bounded logs from a child task (e.g., to inspect PR URLs or failure causes).
- `cancel_task(task_id)` — Cancel a child task.

---

### 3.6 Meta-Orchestration, Network Lockdown Matrix & Observability

#### Single-Job Meta-Orchestrator

- When a user submits a goal to `profile: orchestrator`, `tars-orchestrator` spawns a single bounded Brain `Job` (`depth=0`, `role=orchestrator`) with a scoped Bearer token for `tars-orchestrator:8080/mcp`.
- The Meta-Orchestrator coordinates waves using `spawn_task(...)` and `wait_for_tasks(...)`—preserving full reasoning context with zero persistent Brain state—and passes code between child agents exclusively via Git branches and Pull Requests.

#### Code-Enforced Guardrails (Never Prompt-Only)

- **Hard Recursion Cap (`depth <= 1`):** Only `AgentProfile`s with `orchestration.allowSpawn: true` receive a scoped `/mcp` token; worker profiles (`depth=1`) never receive `tars` MCP config or tokens and are blocked from `tars-orchestrator:8080` by `CiliumNetworkPolicy`.
- **Child & Concurrency Budgets:** Enforce `maxChildren` per parent task (in PostgreSQL) and a global `max_concurrent_tasks` limit aligned with `agent-sandboxes` `ResourceQuota`.
- **Profile Allowlist:** `spawn_task` rejects any profile not explicitly listed in `parent.spec.orchestration.allowedChildProfiles`.
- **Cascade Cleanup:** Cancelling or timing out a parent task automatically cancels all active child tasks and terminates their Hands `SandboxClaim`s.

#### Network Lockdown Matrix (`CiliumNetworkPolicy` / `NetworkPolicy`)

| Pod Role (Namespace) | Allowed Ingress | Allowed Egress |
| --- | --- | --- |
| **`tars-orchestrator`** (`agent-orchestrator`) | `host:8080` (probes/port-forward), `role=orchestrator` Brain pods on `8080` (`/mcp`), `monitoring` namespace on `8080` (`/metrics`), optional Gateway | `kube-apiserver`, PostgreSQL (`5432/TCP`), `kube-dns` (`53/UDP,TCP`). *All other cluster & `world` egress denied.* |
| **Worker Brain `Job`** (`agent-orchestrator`, `role=brain, depth=1`) | None | `sandbox-router` (`agent-sandbox-system`) on `8080/TCP`, `kube-dns` (`53/UDP,TCP`), `world:443/TCP` (LLM APIs; optional `toFQDNs` later). *All RFC1918 & cluster CIDRs denied.* |
| **Meta-Orchestrator `Job`** (`agent-orchestrator`, `role=brain, role=orchestrator, depth=0`) | None | `tars-orchestrator` (`agent-orchestrator`) on `8080/TCP`, `kube-dns` (`53/UDP,TCP`), `world:443/TCP` (LLM APIs; optional `toFQDNs` later). *All RFC1918 & cluster CIDRs denied.* |
| **Hands Pod** (`agent-sandboxes`, `role=hands`) | `sandbox-router` (`app.kubernetes.io/name: sandbox-router`, `app.kubernetes.io/component: sandbox-router` in `agent-sandbox-system`) on `8000/TCP`, `host:8000` (probes) | `kube-dns` (`53/UDP,TCP`), `world:443/TCP` (GitHub/registries). *All RFC1918, `agent-orchestrator`, and `kube-apiserver` traffic denied.* |

#### Observability

- **Prometheus `/metrics` (`prometheus/client_golang`):** Expose task counters (`tars_tasks_total{profile,status}`), task duration histograms, active Brain `Job`s / Hands claims gauges, Hands claim latency, child tasks spawned per parent, and reconciler error counters.
- **Structured JSON Logs (`log/slog`):** Correlate every orchestrator log line with `task_id`, `parent_task_id`, `profile`, `brain_job_name`, and `hands_sandbox_id`.

---

## 4. Proposed `TARS` Repository Layout

```text
tars/
├── README.md
├── LICENSE                          # PolyForm-Noncommercial-1.0.0 (or AGPL-3.0)
├── go.mod                           # Single Go module (shared CRD & Brain Contract types)
├── go.sum
├── .github/workflows/
│   ├── containers.yml               # go test -race ./..., lint, multi-arch GHCR builds
│   └── sync-skill-packs.yml         # Pinned external skill/persona pack OCI builder
├── cmd/
│   ├── tars-orchestrator/           # HTTP API + /mcp + client-go reconciler + /metrics
│   ├── tars-brain-runner/           # Distroless Brain entrypoint (seed-home / run / auth)
│   └── tars-hands/                  # Streamable HTTP MCP execution sandbox server
├── pkg/
│   ├── apis/tars/v1alpha1/          # AgentProfile & SkillPack CRD Go structs
│   └── contract/                    # Shared Brain Contract types (capabilities, mcp_config, skills)
├── internal/
│   ├── orchestrator/                # Task engine, Job/CRD informers, agent-sandbox Go SDK, guardrails
│   ├── store/                       # PostgreSQL (pgx/v5) + embedded SQL migrations
│   │   └── migrations/
│   ├── hands/                       # Workspace confinement, READ_ONLY, PROTECTED_PATHS, git bootstrap
│   └── mcpserver/                   # Streamable HTTP MCP helpers (modelcontextprotocol/go-sdk)
├── build/
│   ├── orchestrator.Dockerfile      # Static Go binary on gcr.io/distroless/static-debian13:nonroot
│   ├── agy-brain.Dockerfile         # tars-brain-runner + agy on gcr.io/distroless/cc-debian13:nonroot
│   └── tars-hands.Dockerfile        # Static tars-hands binary + git/gh/kubectl/helm/jq/rg
├── skills/
│   ├── local/                       # Custom TARS skills & policies
│   └── packs.yaml                   # Pinned external skill/persona pack sources + curated paths
├── deploy/
│   ├── crds/
│   │   ├── agentprofiles.tars.io.yaml
│   │   └── skillpacks.tars.io.yaml
│   ├── profiles/                    # Default AgentProfile & SkillPack CR manifests
│   ├── namespaces/                  # agent-orchestrator & agent-sandboxes (PSA restricted v1.36)
│   ├── limits/                      # LimitRange + ResourceQuota manifests
│   ├── networkpolicies/             # CiliumNetworkPolicy / NetworkPolicy for Brain, Hands, Router
│   ├── helmrelease/                 # bjw-s/app-template HelmRelease + cross-ns RBAC
│   └── sandboxes/                   # Hardened per-repo SandboxTemplate + SandboxWarmPool examples
└── docs/
    └── architecture.md
```

### Repo Hygiene Notes

- **Use standard SHA-1 Git object format** when initializing the new `TARS` repo (`git init --object-format=sha1`, the default) so terminal prompts (`gitstatus`, Starship, Oh My Posh) and all ecosystem tools work seamlessly.
- **Licensing:** Use `PolyForm-Noncommercial-1.0.0` if you want to prohibit commercial use while allowing personal/homelab/academic use (or `AGPL-3.0` if you want OSI open-source with mandatory source-sharing for hosted SaaS). Preserve upstream license notices for any vendored third-party skill packs.

---

## 5. Phased Implementation Roadmap

### Milestone 0 — Pure-Go `TARS` Repo Bootstrap & Brain `Sandbox` → `batch/v1` `Job`
- Create the single-module Go `TARS` repo (`go.mod`, SHA-1 Git format, chosen license, `go test -race ./...` CI) with `cmd/tars-orchestrator` (`sigs.k8s.io/agent-sandbox/clients/go/sandbox` + `k8s.io/client-go` on `gcr.io/distroless/static-debian13:nonroot`), `cmd/tars-brain-runner`, and `cmd/tars-hands` (`github.com/modelcontextprotocol/go-sdk/mcp`).
- Refactor Brain spawning from `agents.x-k8s.io` `Sandbox` CRs to `batch/v1` `Job`s (`backoffLimit: 0`, `activeDeadlineSeconds`, `ttlSecondsAfterFinished`, `ownerReferences` on `task-cfg-<id>`).
- Narrow `agent-orchestrator` RBAC to `batch/jobs`, `configmaps`, `pods`, `pods/log`.
- **Exit Check:** Smoke test succeeds end-to-end with pure-Go orchestrator & Hands, Brain running as a `Job`, automatic cleanup on completion/failure, and zero orphaned `ConfigMap`s.

### Milestone 1 — Async Engine, PostgreSQL Store, Auth, SSE Logs & `/metrics`
- Add PostgreSQL persistence via `jackc/pgx/v5` + embedded `goose` SQL migrations (`tasks` table + JSONB `result_json` + log archiving) and the goroutine/informer K8s reconciler loop.
- Implement Bearer auth middleware (`TARS_API_TOKEN`), `POST /v1/tasks` (`202 Accepted`), `GET /v1/tasks/{id}`, `GET /v1/tasks/{id}/logs` (snapshot + `?follow=true` SSE via `net/http` `http.Flusher`), `POST /v1/tasks/{id}/cancel`, and `prometheus/client_golang` `/metrics`.
- **Exit Check:** Restarting `tars-orchestrator` mid-task cleanly re-attaches to the in-flight Brain `Job`, streams live SSE logs, archives logs to Postgres on completion, and cleans up its Hands `SandboxClaim`.

### Milestone 2 — Configuration CRDs, Brain Contract & Hands Guardrails
- Define and install namespaced `tars.io/v1alpha1` `AgentProfile` and `SkillPack` CRDs (`pkg/apis/tars/v1alpha1`); add a `client-go` dynamic informer (`DynamicSharedInformerFactory`) in `tars-orchestrator` and `GET /v1/profiles`.
- Implement shared `pkg/contract` types (`/task-cfg/capabilities.json` + optional `output_schema.json`) in `tars-orchestrator` and translation in `tars-brain-runner` (`agy --output-format json --json-schema`).
- Add `HANDS_READ_ONLY=true` and `PROTECTED_PATHS` enforcement in `tars-hands`.
- **Exit Check:** Applying a new `AgentProfile` CR via `kubectl` makes it immediately runnable without restarting `tars-orchestrator`; `security-reviewer` enforces read-only mode on both Brain and Hands and returns validated `result_json`.

### Milestone 3 — Pluggable Skill & Persona Pack Integration
- Add pinned skill pack sync (`skills/packs.yaml` → OCI image / ConfigMap) and `SkillPack` mount wiring (`oci` ImageVolume on K8s `1.36` + `configMapRef` fallback).
- Update `tars-brain-runner seed-home` to copy only the profile's declared skills/rules from `/skill-packs` into `~/.gemini/config/skills/` and `~/.gemini/config/rules/`.
- Ship starter `AgentProfile` CRs (`k8s-gitops`, `security-reviewer`, `tdd-implementer`).
- **Exit Check:** Brain pods load only their profile's declared skills via `agy` progressive disclosure while `/skill-packs` stays read-only and Brain remains distroless.

### Milestone 4 — `orchestrator-mcp` & Meta-Orchestrator Agent
- Add stateless Streamable HTTP `/mcp` handler (`github.com/modelcontextprotocol/go-sdk/mcp`) on `tars-orchestrator` (`list_profiles`, `spawn_task`, `get_task`, `wait_for_tasks`, `get_task_logs`, `cancel_task`) and `GET /v1/tasks/{id}/tree`.
- Implement per-parent scoped Bearer tokens, `depth <= 1`, `maxChildren`, `allowedChildProfiles`, global concurrency limits, cascade cancellation, and separate `CiliumNetworkPolicy` rules for `depth=0` vs. `depth=1`.
- **Exit Check:** Submitting one goal to `profile: orchestrator` spawns parallel worker `Job`s + a `security-reviewer` `Job`, waits via `wait_for_tasks`, returns a consolidated summary with PRs, and cancelling the parent terminates active children.

### Milestone 5 — Multi-Repo Pools, Extra Harnesses & Triggers
- Deploy per-repo `SandboxTemplate`s (hot warm pools, scale-from-zero cold templates, optional `gvisor`/`kata` `runtimeClassName`) plus a generic toolchain template for ad-hoc repos.
- Plug in a second Brain harness image (e.g., `claude-brain` with `secretEnvRef` or deterministic `verifier-runner`) conforming to the Brain Contract.
- Layer on GitHub triggers (`@tars` PR/issue comments), scheduled audit `CronJob`s, or chat/UI frontends on top of `/v1/tasks`.
