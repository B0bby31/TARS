# Deployment

**Today** the task API's manifests in `deploy/` are applied by Flux. The session API's are in `deploy/sessions/`, a kustomization that includes the orchestrator release and switches it to `TARS_MODE=sessions`; it is opt-in until cutover and **has not been applied to a cluster**. `deploy/e2e/sessions/` is its kind overlay.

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
| `deploy/crds/` | `spec.limits`, `spec.sandbox.warmPool` and `spec.brain.sessionMeta` on `AgentProfile`. Done. |
| `deploy/networkpolicies/` | See [trust boundaries](../security/trust-boundaries.md#network-policy). The default deny and the session sandbox rules are in `deploy/sessions/`; reviewed by hand, not enforced on any cluster yet. |
| `deploy/limits/` | Review for two containers plus VM overhead; storage quota for hibernating profiles. |
| `deploy/helmrelease/` | `replicas >= 2`, internal port, new configuration. A release for the stream proxy. |
| `deploy/profiles/` | Task profiles, removed at cutover. Session profiles are in `deploy/sessions/profiles.yaml`. |
| `deploy/sandboxes/` | Task sandboxes, removed at cutover. `deploy/sessions/sandboxes.yaml` has one template and pool per profile: `brain` and `hands` containers, Kata runtime class, shared group, node pool selector and toleration, one projected token per container. A test keeps it in step with the runtime. |

## Orchestrator configuration

Existing environment variables are kept, with task names renamed to sessions; Brain `Job` settings are dropped. Added:

| Setting | Purpose |
| --- | --- |
| `TARS_INTERNAL_ADDR` | Relay attach, repository tokens and probes (`:8081`). |
| `TARS_RUNTIME=kubernetes`, `TARS_WORKSPACES_FILE` | Session sandboxes; the list of repositories. |
| Direct database URL | For `LISTEN`; must bypass a transaction-mode pooler. |
| Viewer signing key, stream proxy URL | Live views. |
| Object storage endpoint, bucket, credentials | Artifacts. |
| Retention windows, grace periods, `TARS_INTERRUPT_TTL_SECONDS` | Pruning, engine deadlines, interrupt expiry. |
| `TARS_CONTROL_URL` | Where agents that delegate reach `/mcp`: the API's Service. Unset in a cluster, no session can spawn. |
| `POD_NAME` | This replica's identity for the `tars-orchestrator-leader` Lease (15 s lease, 10 s renew). |
| `TARS_RELAY_GRACE_SECONDS` | How long a session waits for a relay whose connection dropped (60). |

## RBAC

| | Permissions |
| --- | --- |
| **Kept** | Read `AgentProfile` and `SkillPack`; manage `SandboxClaim` and read `Sandbox` in `agent-sandboxes`. |
| **Added** | One `Lease`; create token reviews (a `ClusterRole`); read pods and pod logs in `agent-sandboxes`; read repository token Secrets, by name; read `SandboxTemplate` and `SandboxWarmPool` objects. |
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
| One Brain image per harness | `distroless/cc` | `tars-brain-runner` and the harness (`build/session-brain.Dockerfile`: targets `claude` and `e2e`). |
| `tars-hands` | `debian:trixie-slim` | MCP server, `git`, `gh`, `kubectl`, `helm`, `jq`, `ripgrep`. |
| Skill packs | OCI artifacts | Mounted as image volumes. |

## Upgrades

The orchestrator rolls one replica at a time; sessions continue. Sandboxes are never upgraded in place: a session keeps its images, and a template change rolls the pool. Operators keep each profile and its template in step.
