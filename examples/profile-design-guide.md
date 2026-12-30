# Developing with TARS: Profile Design & Workspace Onboarding Guide

This guide captures practical recommendations for designing `AgentProfile`s, specialized **Hands** containers, `SandboxWarmPool`s, and `SkillPack`s for real development on TARS, plus a blueprint for automating profile generation when new workspaces are added in the future.

For a concrete reference implementation applying these principles to TARS itself, see [`examples/tars-dev/`](./tars-dev/README.md).

---

## 1. How to Develop Effectively with TARS

TARS works best when treated as an orchestrator of **asynchronous, bounded, self-verifying work units**, rather than a remote copy of a local IDE.

### Start with Human-as-Lead, then graduate to Meta-Orchestrator waves

| Mode | Coordinator | Best for | Recommended setup |
| --- | --- | --- | --- |
| **Mode A — Direct specialist sessions** | Human | Bootstrapping a new workspace, tuning prompts/Hands images/timeouts, debugging harness behavior | Dispatch directly to one worker profile (`*-go-engineer`, `*-k8s-ops`, etc.), then follow with a read-only `*-security-reviewer` session. |
| **Mode B — Meta-Orchestrator waves** | Brain-only `lead` profile | Mature workspaces with green specialist profiles and multi-layer features | Give `lead` zero Hands access (`hands.provider: none`, `tars.io/control-plane: "true"`). Run strict waves: **Design** (read-only architect → disjoint plan) → **Parallel Implementation** (non-overlapping domain workers) → **QA & Security Gate** (verifiers + read-only reviewer). |

Keep `resolveChildInterrupts: false` initially so humans remain the approval gate for unexpected permission requests. Close finished child sessions promptly to release warm-pool sandboxes.

---

## 2. Profile, Hands & SkillPack Design Principles

### Compartmentalize by blast radius
- Aim for **5–7 focused profiles per stack** — enough to isolate distinct toolchains, permissions, and egress needs without creating warm-pool sprawl or routing confusion.
- Avoid an "all-in-one" sandbox container that bundles compilers, cluster CLIs, browsers, and write access together: it defeats TARS's core isolation model and enlarges the blast radius of prompt injection or hostile dependencies.

### Separate hard boundaries from soft guardrails
Treat each control honestly for what it actually enforces:

- **Hard boundaries** (cannot be bypassed from inside a running session):
  - **Brain vs. Hands container split** — model credentials stay in Brain; repository tokens and untrusted execution stay in Hands.
  - **Brain-only `lead`** (`hands.provider: none`) — no workspace volume, no repository token, control-plane `/mcp` only.
  - **`HANDS_READ_ONLY=true`** — unregisters and rejects `write_file`, `edit_file`, and `run_command` for planners and reviewers.
  - **Distinct projected token audiences** (`tars-attach` vs. `tars-workspace-token`) and `automountServiceAccountToken: false`.
  - **External repository controls** — branch protection, CODEOWNERS, and repo tokens scoped away from protected branches and CI workflows.
- **Soft guardrails** (prevent accidental drift, not a security boundary against `run_command`):
  - **`PROTECTED_PATHS`** only constrains `write_file` and `edit_file`. On writable profiles, `run_command` can still write anywhere in `/workspace`. Pair it with read-only review profiles, CI checks, and human PR approval.

### Build Hands images around self-verification
An autonomous agent is only as reliable as the feedback loop inside its Hands container. Include **fast, offline, deterministic verifiers** alongside editing tools:
- **Backend / data layers:** language compiler + race/lint/vuln tools (`go test -race`, `staticcheck`, `govulncheck`) and rootless ephemeral databases (e.g., `tars-pg-ephemeral` storing state in `/tmp`) so agents actually test migrations and concurrency under `readOnlyRootFilesystem: true`.
- **Platform / infra:** `helm`, `kustomize`, `kubeconform`, `hadolint`, `shellcheck`, `yamllint`, `yq`.
- **Web / UI / client QA:** headless or desktop Chromium + CDP + `Xvnc` (inspired by [`agent-infra/sandbox`](https://github.com/agent-infra/sandbox)), isolated from cluster CLIs and production databases.
- **API / docs:** schema linters (e.g., `vacuum`), codegen toolchains, and JSON/YAML validators.
- Size `COMMAND_TIMEOUT_SECONDS` and `MAX_OUTPUT_BYTES` realistically for builds and test suites, and require every worker policy to run its verification gate after the final edit and report exact commands/exit statuses.

### Size warm pools selectively
Warm pods hold memory, CPU, and quota (and PVCs when hibernation is enabled):
- Set **`replicas: 1`** (or higher) only for frequent, low-latency roles (primary coder, read-only reviewer, `lead`).
- Set **`replicas: 0`** (cold-start on demand) for heavier or occasional roles such as browser QA and spec/docs generation.

### Use small, curated, SHA-pinned SkillPacks
Drawing from modular skill libraries such as [`sickn33/agentic-awesome-skills`](https://github.com/sickn33/agentic-awesome-skills):
- Attach **3–6 crisp, role-scoped `SKILL.md` playbooks per profile** rather than dumping a large catalog into every agent's context.
- Pin upstream sources by **40-character commit SHA** (with license metadata) via `tars-skillpack` / `packs.yaml`.
- Use **`outputSchema` + `submit_result`** for non-coding roles (architect plans, QA reports, security verdicts) so humans and parent `lead` agents receive structured, machine-checkable results.
- Use **`publish_artifact`** for screenshots, traces, diffs, or audit reports that should outlive the sandbox.

### Tame cold dependency caches
Because warm pools intentionally start with empty workspaces and fresh `emptyDir`s, every session pays clone + package download time:
- **Pre-warm dependency caches** inside domain Hands images when a workspace's lockfiles stabilize (e.g., copy `go.mod`/`go.sum` or `package-lock.json` at image build time into a cache directory configured via `GOMODCACHE` or `npm_config_cache`).
- **Use hibernation PVCs** for long-lived feature branches iterated across multiple turns over hours or days (once `session/load` replay is verified for your harness).

---

## 3. Recommended Bootstrapping Order

Grounded in the current verification gaps tracked in [`docs/architecture/open-questions.md`](../docs/architecture/open-questions.md):

1. **Verify harness auth and security first** with one real login (`agy` or Claude): confirm deny rules hold under ACP, hostile workspace config is ignored, symlinks outside `/workspace` are refused, HTTP MCP servers with headers work, and `submit_result` completes.
2. **Run real small PRs through one writable specialist** (e.g., `*-go-engineer`): measure clone and cache times, tune `COMMAND_TIMEOUT_SECONDS`, memory limits, and `POLICY.md`.
3. **Add the read-only security reviewer gate and `tars-stream-proxy` live views**: watching `terminal_pty` and `vnc` streams makes diagnosing stalled runs fast and transparent.
4. **Enable `lead` wave orchestration and tighten egress**: turn on per-role Cilium FQDN allowlists instead of broad `world:443` once you have observed the exact domains each role needs.

---

## 4. Future Vision: Automated Workspace Onboarding & Profile Generation

When TARS gains dynamic workspace registration in the future, onboarding a new repository can automatically trigger a **profile-scaffolding workflow** that proposes the tailored profiles, Hands images, warm pools, and skills required for that repository.

```mermaid
flowchart LR
    Add["Workspace Registered<br/>(repo + defaultRef)"] --> Discover["1. Read-Only Discovery<br/>(hands-readonly session)"]
    Discover --> Generate["2. Scaffold Generation<br/>(structured spec + templates)"]
    Generate --> Validate["3. Offline Validation<br/>(kustomize, contract checks,<br/>hadolint, schema lint)"]
    Validate --> PR["4. GitOps Pull Request<br/>(human review required)"]
    PR --> Apply["5. Flux / Helm Applies<br/>Pools & Profiles"]
```

### Stage 1: Read-only repository discovery
A short-lived session running on a minimal `hands-readonly` sandbox inspects the new repository (without executing repo code or holding write credentials) and emits a structured discovery document (`submit_result`):
- **Languages & runtimes** (e.g., Go `go.mod`, Node `package.json`, Python `pyproject.toml`, Rust `Cargo.toml`) and version constraints.
- **Test & verification commands** inferred from `Makefile`, `justfile`, CI configs (read as text only), and package scripts.
- **Service & media dependencies** (PostgreSQL, Redis, headless browser/Playwright/Chromium, `helm`/`kustomize`, OpenAPI/Protobuf codegen).
- **Sensitive & cross-boundary paths** (`.github/workflows/**`, `infra/`, `deploy/`, `migrations/`, generated files) to seed `PROTECTED_PATHS` and role ownership boundaries.
- **Candidate egress domains** (language registries, container registries, git host) to seed optional Cilium FQDN rules.

### Stage 2: Scaffold generation
From the discovery document, a deterministic generator (optionally refined by a specialist profile) produces a self-contained bundle mirroring [`examples/tars-dev/`](./tars-dev/README.md):
- A minimal role roster (always starting with `lead`, read-only `architect`, read-only `security-reviewer`, plus only the writable domain roles the repository actually needs).
- Role-scoped Hands Dockerfiles pre-loaded with **offline verifiers** and optional build-time dependency cache pre-warming.
- `capabilities.json` and `skills.json` ConfigMaps drawing curated, SHA-pinned skills from an approved `SkillPack` catalog (e.g., `packs.yaml` with internal + audited upstream entries).
- `SandboxTemplate`, `SandboxWarmPool` (defaulting heavy/rare roles to `replicas: 0`), and `AgentProfile` manifests with calibrated limits, `liveViews`, `outputSchema`, and `PROTECTED_PATHS`.
- An optional `strict-egress` Cilium policy overlay listing the discovered FQDN allowlists.

### Stage 3: Offline validation
Before proposing anything, CI runs the same automated checks as [`examples/tars-dev/scripts/validate.py`](./tars-dev/scripts/validate.py):
- `kustomize build` on base and overlays (plus `kubeconform` and `yamllint`).
- Strict `pkg/contract` schema checks on `capabilities.json` and `skills.json`, and skill/rule key resolution.
- Security invariants: Pod Security `restricted`, Kata placement, `automountServiceAccountToken: false`, Brain/Hands secret and token-audience isolation, control-plane label restricted to `hands.provider: none`, and `HANDS_READ_ONLY` alignment.
- `hadolint` on generated Hands Dockerfiles and `shellcheck` on helper scripts.

### Stage 4: GitOps PR gate (trust boundary requirement)

> **Critical security invariant:** Per [`docs/architecture/security/trust-boundaries.md`](../docs/architecture/security/trust-boundaries.md), the model-credential Secret lives in `agent-sandboxes`, so **whoever can modify `SandboxTemplate`s can mount it**.
>
> Automated workspace onboarding must **never** apply generated `SandboxTemplate`s, RBAC, or egress rules directly to a cluster. It must open a **GitOps Pull Request** for human review and approval before Flux or Helm reconciles the new pools and profiles.

### Suggested API / data hooks when building this
- Reuse the structured discovery output as a versioned manifest (e.g., `tars-workspace.yaml` or a CRD/annotation) so re-running onboarding after major stack changes stays idempotent and diff-friendly.
- Pair with [`docs/architecture/open-questions.md`](../docs/architecture/open-questions.md) #2 (exposing workspace diff/branch/PR metadata) and #3 (enforcing per-role FQDN egress) so onboarding can close the loop cleanly from workspace registration to ready-to-use, least-privilege profiles.
