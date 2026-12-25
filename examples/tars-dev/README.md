# `tars-dev`: Compartmentalized `agy`-Brain Profiles for Developing TARS

A ready-to-adapt blueprint of **7 `AgentProfile`s**, **7 `SandboxTemplate` + `SandboxWarmPool` pairs**, **5 specialized Hands container images**, **modular policies/rules/skills**, and **4 Kustomize overlays** designed so TARS can develop itself safely using `agy` (`build/agy-brain.Dockerfile`) as the Brain harness. For the underlying design principles and future automated workspace-onboarding vision, see [`examples/profile-design-guide.md`](../profile-design-guide.md).

> **Status:** Validated offline (`kustomize build`, `yq`, `bash -n`, and `scripts/validate.py` enforcing TARS's CRD, `pkg/contract`, and security invariants). Like the rest of TARS's Kubernetes manifests, this suite has **not yet been applied to a live cluster** or run with a live `agy` OAuth login (see [`docs/architecture/open-questions.md`](../../docs/architecture/open-questions.md)).

## Architecture

```mermaid
flowchart TB
    Client["Client (API / AG-UI)"] --> Lead["tars-lead (Brain only)<br/>tars MCP, no Hands, no repo"]

    subgraph Wave1["Wave 1 — Design"]
        Arch["tars-architect<br/>hands-readonly (RO)"]
    end

    subgraph Wave2["Wave 2 — Parallel Implementation"]
        Go["tars-go-engineer<br/>hands-go-dev + ephemeral PG"]
        K8s["tars-k8s-ops<br/>hands-k8s-ops (helm/kustomize)"]
        Docs["tars-spec-docs<br/>hands-spec-docs (vacuum/typegen)"]
    end

    subgraph Wave3["Wave 3 — QA & Security Gate"]
        Web["tars-web-qa<br/>hands-web-qa (Chromium/CDP/VNC)"]
        Sec["tars-security-reviewer<br/>hands-readonly (RO)"]
    end

    Lead --> Arch
    Lead --> Go
    Lead --> K8s
    Lead --> Docs
    Lead --> Web
    Lead --> Sec
```

## Design Inspiration

- **[`agent-infra/sandbox`](https://github.com/agent-infra/sandbox)** — Inspired the rich browser/CDP/VNC + Node toolchain in `hands-web-qa`, **re-architected around TARS's compartmentalization**: instead of bundling every tool into one monolithic container, each role gets *only* the binaries and write scope it needs, separated from the Brain's credentials by container boundary.
- **[`sickn33/agentic-awesome-skills`](https://github.com/sickn33/agentic-awesome-skills)** — Inspired the modular `SKILL.md` playbook library (`base/skills/skills/*/SKILL.md` with YAML frontmatter, workflows, checklists, and anti-patterns), paired with shared rules (`base/skills/rules/`) and role policies (`base/skills/policies/`). See `base/skills/packs.yaml` for a commented example of pinning curated upstream skills by 40-character commit SHA.

## Compartmentalization Matrix

| Profile | Warm Pool (`replicas`) | Hands Image | Read-Only | Live Views | `outputSchema` | `PROTECTED_PATHS` (extra over `.git`) | Key Tools Included |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `tars-lead` | `tars-dev-lead` (`1`) | *(none — Brain only)* | n/a | none | no | n/a | Control-plane `tars` MCP only (`tars.io/control-plane: "true"`) |
| `tars-architect` | `tars-dev-architect` (`1`) | `hands-readonly` | **yes** | none | yes | n/a (`HANDS_READ_ONLY=true`) | `git`, `ripgrep` only |
| `tars-go-engineer` | `tars-dev-go` (`1`) | `hands-go-dev` | no | `terminal_pty` | no | `.github/workflows/**,charts/**,deploy/**,build/**` | Go 1.26 (CGO/race), `govulncheck`, `staticcheck`, PostgreSQL + `tars-pg-ephemeral` |
| `tars-k8s-ops` | `tars-dev-k8s` (`1`) | `hands-k8s-ops` | no | `terminal_pty` | no | `.github/workflows/**,cmd/**,internal/**,pkg/**,docs/api/**` | `kubectl`, `helm`, `kustomize`, `kubeconform`, `yq`, `hadolint`, `shellcheck`, `yamllint` |
| `tars-web-qa` | `tars-dev-web` (`0`) | `hands-web-qa` | no | `vnc`, `terminal_pty` | yes | `.github/workflows/**,charts/**,deploy/**,build/**,internal/store/postgres/**` | Chromium (CDP `:9222`), `Xvnc`, `openbox`, `scrot`, `xdotool`, Node 22, Go 1.26 (for `hack/stock-client.sh`) |
| `tars-spec-docs` | `tars-dev-docs` (`0`) | `hands-spec-docs` | no | `terminal_pty` | no | `.github/workflows/**,cmd/**,internal/**,charts/**,deploy/**,build/**` | Go 1.26 (`CGO_ENABLED=0`), `vacuum`, `yq`, Python `jsonschema`/`pyyaml` |
| `tars-security-reviewer` | `tars-dev-security` (`1`) | `hands-readonly` | **yes** | none | yes | n/a (`HANDS_READ_ONLY=true`) | `git`, `ripgrep` only |

> **Remember:** `PROTECTED_PATHS` only guards `write_file` and `edit_file` against accidental edits — `run_command` can still write anywhere in `/workspace`. Only `HANDS_READ_ONLY=true` (`tars-architect`, `tars-security-reviewer`) and Brain-only sandboxes (`tars-lead`) are hard write boundaries.

## Layout

```text
examples/tars-dev/
├── base/
│   ├── kustomization.yaml          # Base bundle + generates ConfigMap/tars-dev-skills
│   ├── manifests/
│   │   ├── profile-configs.yaml    # Per-profile capabilities.json & skills.json ConfigMaps
│   │   ├── sandboxes.yaml          # 7 SandboxTemplates + 7 SandboxWarmPools
│   │   └── profiles.yaml           # 7 AgentProfiles (harness: agy)
│   └── skills/
│       ├── packs.yaml              # tars-skillpack manifest (with commented upstream pin)
│       ├── skillpack-crds.yaml     # SkillPack CRD
│       ├── policies/               # 7 role policies (loaded via policyFrom)
│       ├── rules/                  # 3 shared rules
│       └── skills/                 # 10 modular SKILL.md playbooks
├── containers/
│   ├── hands-readonly.Dockerfile
│   ├── hands-go-dev.Dockerfile
│   ├── hands-k8s-ops.Dockerfile
│   ├── hands-web-qa.Dockerfile
│   ├── hands-spec-docs.Dockerfile
│   └── scripts/tars-pg-ephemeral.sh
├── overlays/
│   ├── kind-no-kata/               # Removes Kata runtimeClassName/nodeSelector/tolerations
│   ├── hibernation/                # PVC-backed workspace + agy conversations/ on tars-dev-go
│   ├── oci-skillpacks/             # Swaps ConfigMap skills volume for OCI ImageVolume
│   └── strict-egress/              # Example per-role Cilium FQDN egress policies
└── scripts/
    ├── build-hands.sh              # Builds/pushes/kind-loads all 5 Hands images
    └── validate.py                 # Offline invariant checker (kustomize + yq + python3)
```

## Quickstart

### 1. Build the specialized Hands images

```sh
# Push to your registry (multi-arch example):
REGISTRY=ghcr.io/b0bby31/tars TAG=dev PLATFORM=linux/amd64,linux/arm64 \
  ./examples/tars-dev/scripts/build-hands.sh --push

# Or load into a local kind cluster:
REGISTRY=ghcr.io/b0bby31/tars TAG=latest KIND_CLUSTER=tars-e2e \
  ./examples/tars-dev/scripts/build-hands.sh --kind-load
```

All Dockerfiles require the repository root as the build context (handled automatically by `build-hands.sh`) and accept `HANDS_IMAGE` to choose the source `tars-hands` binary.

### 2. Create the `agy` OAuth Secret

Each `seed-home` init container mounts `agy-oauth-bundle` (key `oauth-seed.tar.gz`) in `agent-sandboxes`. Generate it with `tars-brain-runner auth` as documented in [`deploy/agy/agy.yaml`](../../deploy/agy/agy.yaml).

### 3. Check cluster quota & apply

With default warm-pool replicas (`1` each for `lead`, `architect`, `go`, `k8s`, `security`; `0` for `web` and `docs`), **5 warm pods** run at idle (plus active bursts). Adjust `ResourceQuota` in `agent-sandboxes` accordingly if using the defaults from `charts/tars/values.yaml` (`pods: "12"`).

```sh
# Production (Kata + dedicated sandbox nodes):
kubectl apply -k examples/tars-dev/base

# Local kind cluster without Kata:
kubectl apply -k examples/tars-dev/overlays/kind-no-kata
```

Optional overlays:
- **Hibernation (`tars-go-engineer`):** `kubectl apply -k examples/tars-dev/overlays/hibernation` — converts `workspace` and `brain-state` (`/home/brain/.gemini/antigravity-cli/conversations`) to PVCs. Note: `agy`'s `session/load` replay and `operatingMode: Suspended` are not yet verified on a cluster.
- **OCI SkillPacks:** stage with `tars-skillpack stage --manifest examples/tars-dev/base/skills/packs.yaml --pack tars-dev --out /tmp/sp`, build with `build/skillpack.Dockerfile`, push, then apply `examples/tars-dev/overlays/oci-skillpacks`.
- **Strict FQDN Egress (Cilium):** `kubectl apply -k examples/tars-dev/overlays/strict-egress` — verify the exact domains required by your `agy` auth flow and remove the broad `world:443` rule in `deploy/networkpolicies/network-policies.yaml` before enforcing.

### 4. Start a `tars-lead` session

```sh
curl -N \
  -H "Authorization: Bearer ${TARS_API_TOKEN}" \
  -H "Content-Type: application/json" \
  -H "Accept: text/event-stream" \
  -d '{
    "threadId": "tars-dev-demo",
    "runId": "run-1",
    "protocolVersion": "1.0",
    "forwardedProps": { "profile": "tars-lead" },
    "messages": [{
      "id": "m1",
      "role": "user",
      "content": "Plan and implement a focused fix in internal/httpapi with tests and run a security review before reporting back."
    }]
  }' \
  "http://${TARS_API_ADDR}/v1/sessions"
```

## Adapting for Another Application

1. Copy `examples/tars-dev/` to `examples/<your-app>/`.
2. Swap the Hands Dockerfiles for your stack (e.g., `hands-python-ml`, `hands-rust-api`, `hands-mobile-qa`).
3. Update `base/skills/policies/`, `base/skills/rules/`, and `base/skills/skills/` — or pin curated skills from `sickn33/agentic-awesome-skills` in `base/skills/packs.yaml`.
4. Adjust `PROTECTED_PATHS`, `outputSchema`, `allowedChildProfiles`, and warm-pool `replicas` to match your team topology and cluster capacity.
5. Update `scripts/validate.py`'s `EXPECTED_PROFILES` and `EXPECTED_DOCKERFILES`, then run it offline before applying.
