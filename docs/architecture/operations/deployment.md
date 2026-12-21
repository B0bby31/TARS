# Deployment

**Today** everything in `deploy/` is applied by Flux. The rebuild extends these manifests; delivery does not change.

## Namespaces

| Namespace | Contents |
| --- | --- |
| `agent-orchestrator` | `tars-orchestrator`, `tars-stream-proxy`, PostgreSQL, `AgentProfile` and `SkillPack` objects, repository token Secrets. |
| `agent-sandboxes` | Session sandboxes, their volumes, per-profile templates, pools and ConfigMaps, claims, the model credential Secret. |
| `agent-sandbox-system` | `agent-sandbox` controller and `sandbox-router` (third-party). |

Both TARS namespaces enforce Pod Security `restricted`. Sandboxes run under the Kata runtime class on their own node pool, so a compromised sandbox node holds no control-plane secret.

## Manifest changes

| Path | Change |
| --- | --- |
| `deploy/crds/` | Add `spec.limits` to `AgentProfile`. |
| `deploy/networkpolicies/` | See [trust boundaries](../security/trust-boundaries.md#network-policy). |
| `deploy/limits/` | Review for two containers plus VM overhead; storage quota for hibernating profiles. |
| `deploy/helmrelease/` | `replicas >= 2`, internal port, new configuration. A release for the stream proxy. |
| `deploy/profiles/` | Add `limits`; review which profiles are writable. |
| `deploy/sandboxes/` | One template and pool per profile, written by the operator: `brain` and `hands` containers, `seed-home`, Kata runtime class, shared group, node pool toleration. |

## Orchestrator configuration

Existing environment variables are kept, with task names renamed to sessions; Brain `Job` settings are dropped. Added:

| Setting | Purpose |
| --- | --- |
| Internal listen address | Relay attach (`:8081`). |
| Direct database URL | For `LISTEN`; must bypass a transaction-mode pooler. |
| Viewer signing key, stream proxy URL | Live views. |
| Object storage endpoint, bucket, credentials | Artifacts. |
| Retention windows, grace periods | Pruning and engine deadlines. |
| Lease name and timings | Leader election. |

## RBAC

| | Permissions |
| --- | --- |
| **Kept** | Read `AgentProfile` and `SkillPack`; manage `SandboxClaim` and read `Sandbox` in `agent-sandboxes`. |
| **Added** | One `Lease`; create token reviews; read pods and pod logs in `agent-sandboxes`; read repository token Secrets; read `SandboxTemplate` and `SandboxWarmPool` objects. |
| **Removed** | Jobs, per-task ConfigMaps and Secrets, pods and pod logs in `agent-orchestrator`. |

Sandboxes and the stream proxy have no Kubernetes permissions.

## Sizing

| Component | Scales with |
| --- | --- |
| `tars-orchestrator` | Client streams and attached relays. Two replicas minimum. |
| Session sandboxes | Sessions in `starting`, `running`, `idle` or `awaiting_interrupt`: one Kata VM each. Bounded by concurrency caps. |
| Warm pools | Profiles × replicas, independent of the number of workspaces. |
| PostgreSQL | Event write rate; retention bounds the log. |
| `tars-stream-proxy` | Concurrent viewers. |

## Images

| Image | Base | Contents |
| --- | --- | --- |
| `tars-orchestrator`, `tars-stream-proxy` | `distroless/static` | One static Go binary each. |
| One Brain image per harness | `distroless/cc` | `tars-brain-runner` and the harness. |
| `tars-hands` | `debian:trixie-slim` | MCP server, `git`, `gh`, `kubectl`, `helm`, `jq`, `ripgrep`. |
| Skill packs | OCI artifacts | Mounted as image volumes. |

## Upgrades

The orchestrator rolls one replica at a time; sessions continue. Sandboxes are never upgraded in place: a session keeps its images, and a template change rolls the pool. Operators keep each profile and its template in step.
