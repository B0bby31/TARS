# Deployment

**Today** `deploy/` holds the session API's manifests, applied by Flux; they **have not been applied to a cluster**. `deploy/e2e/app/` is the kind overlay: the fake harness, no Kata, no Cilium policies.

`charts/tars/` is a Helm chart that renders the same objects from values: pools and profiles are derived from one another, and the orchestrator's Role from the workspaces. CI publishes the chart to `oci://ghcr.io/b0bby31/charts/tars` via `.github/workflows/helm-chart.yml`. Chart 0.1.0 was installed on a cluster on 2026-12-24 (agent-sandbox v1.0.14, Cilium, runc without Kata) and a session on the `agy` pool ran a turn; [open question 6](../open-questions.md#6-what-has-not-run-on-a-cluster) lists what that run left out. The e2e scripts still use `deploy/`; keep the two in step until one replaces the other.

## Namespaces

| Namespace | Contents |
| --- | --- |
| `agent-orchestrator` | `tars-orchestrator`, `tars-stream-proxy`, PostgreSQL, `AgentProfile` and `SkillPack` objects, repository token Secrets. |
| `agent-sandboxes` | Session sandboxes, their volumes, per-profile templates, pools and ConfigMaps, claims, the model credential Secret. |
| `agent-sandbox-system` | `agent-sandbox` controller and `sandbox-router` (third-party). |

Both TARS namespaces enforce Pod Security `restricted`. Sandboxes run under the Kata runtime class on their own node pool, so a compromised sandbox node holds no control-plane secret.

## Manifests

| Path | Contents |
| --- | --- |
| `deploy/crds/` | `AgentProfile` and `SkillPack`. |
| `deploy/helmrelease/` | The orchestrator: two replicas, API and internal ports, its Roles. |
| `deploy/views/` | Opt-in live views: the stream proxy and its policy, the view-port rule for sandboxes, a desktop sandbox and the `browser` profile. Needs the ConfigMap and Secret its header names. |
| `deploy/agy/` | Opt-in `agy` harness: its profile configuration, a pool whose Brain home is seeded by an init container, and the `agy` profile. Needs the Secret `agy-oauth-bundle`. |
| `deploy/hibernation/` | Opt-in hibernation: a pool whose sandboxes keep the workspace and harness state on volume claims, and the `resumable` profile. Needs a default StorageClass. |
| `deploy/rbac/` | Token reviews (a `ClusterRole`); the sandbox pods' service account. |
| `deploy/workspaces/` | The repositories sessions may work in. |
| `deploy/profiles/` | `default`, `reviewer` and `lead`. |
| `deploy/sandboxes/` | One template and pool per profile: `brain` and `hands` containers, Kata runtime class, shared group, node pool selector and toleration, one projected token per container, `networkPolicyManagement: Unmanaged`. A test keeps it in step with the runtime. |
| `deploy/networkpolicies/` | See [trust boundaries](../security/trust-boundaries.md#network-policy). |
| `deploy/limits/` | To review for two containers plus VM overhead; storage quota for hibernating profiles. |

Every `SandboxTemplate` says who manages its network policy: `Unmanaged` in `deploy/`, where the Cilium policies govern; `Managed` by default in the chart (`sandboxes.networkPolicy.mode`), which writes the rules itself ([ADR 0018](../decisions/0018-sandbox-network-policy-management.md)).

## Orchestrator configuration

| Setting | Purpose |
| --- | --- |
| `TARS_API_TOKEN`, `DATABASE_URL` | The API's bearer token; PostgreSQL. From the `tars-orchestrator-secrets` Secret. |
| `TARS_LISTEN_ADDR`, `TARS_LOG_LEVEL` | The API's address (`:8080`); `DEBUG`, `INFO`, `WARN` or `ERROR`. |
| `TARS_NAMESPACE`, `TARS_SANDBOX_NAMESPACE` | Where profiles and the lease live; where sandboxes run. |
| `TARS_SANDBOX_SERVICE_ACCOUNT` | The service account sandbox pods run as (`tars-sandbox`). A token of any other is refused at attach and for the repository token. |
| `TARS_MAX_ACTIVE_SESSIONS`, `TARS_MAX_QUEUED_SESSIONS` | Admission. |
| `TARS_INTERNAL_ADDR` | Relay attach, repository tokens and probes (`:8081`). |
| `TARS_RUNTIME=kubernetes`, `TARS_WORKSPACES_FILE` | Session sandboxes; the list of repositories. |
| Direct database URL | For `LISTEN` and the admission lock, each on a connection of its own; must bypass a transaction-mode pooler. |
| `TARS_VIEWER_SIGNING_KEY` (or `_FILE`), `TARS_STREAM_URL`, `TARS_VIEW_TOKEN_TTL_SECONDS` | Live views, from the optional Secret `tars-live-views`: the Ed25519 key viewer tokens are signed with, the stream proxy as clients reach it, token lifetime (300). Without the first two, `liveViews` is empty. |
| `TARS_ARTIFACT_S3_BUCKET`, `_ENDPOINT`, `_ACCESS_KEY_ID`, `_SECRET_ACCESS_KEY` | The artifact bucket, from the optional Secret `tars-artifact-store`. No bucket, `artifacts` is `false`. Any S3-compatible store with SigV4 presigning and `x-amz-checksum-sha256`. |
| `TARS_ARTIFACT_S3_REGION`, `_PUBLIC_ENDPOINT`, `_PATH_STYLE`, `TARS_ARTIFACT_MAX_BYTES` | Region (`us-east-1`); the store as clients reach it, when downloads use another address than sandboxes do; path-style addressing (`true`); size limit (1 GiB). |
| Retention windows, grace periods, `TARS_INTERRUPT_TTL_SECONDS` | Pruning, engine deadlines, interrupt expiry. |
| `TARS_CONTROL_URL` | Where agents that delegate reach `/mcp`: the API's Service. Unset in a cluster, no session can spawn. |
| `POD_NAME` | This replica's identity for the `tars-orchestrator-leader` Lease (15 s lease, 10 s renew). |
| `TARS_RELAY_GRACE_SECONDS` | How long a session waits for a relay whose connection dropped (60). |
| `TARS_SHUTDOWN_DELAY_SECONDS` | How long a replica told to stop serves on, not ready, before it closes anything (0; the manifests and the chart set 5, with a 45 s termination grace period). |

A setting that does not parse stops the start instead of reading as its default: a number that is not a whole number in range, `TARS_RUNTIME` other than `kubernetes` or unset, `TARS_RUNTIME=kubernetes` without `DATABASE_URL`.

## RBAC

| | Permissions |
| --- | --- |
| **Kept** | Read `AgentProfile`; manage `SandboxClaim` and read `Sandbox` in `agent-sandboxes`. |
| **Added** | One `Lease`; create token reviews (a `ClusterRole`); read pods and pod logs in `agent-sandboxes`, by name; read repository token Secrets, by name; read `SandboxTemplate` and `SandboxWarmPool` objects. |
| **Removed** | Jobs, per-task ConfigMaps and Secrets, pods and pod logs in `agent-orchestrator`, `SkillPack`. |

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
| `hands-desktop` | `tars-hands` | Adds `Xvnc`, `openbox`, Chromium (`build/hands-desktop.Dockerfile`). |
| Skill packs | OCI artifacts | Mounted as image volumes. |

CI builds every image: `session-brain` and its `e2e` stage (tags ending in `-e2e`), `agy-brain`, and `hands-desktop` on the `tars-hands` of the same commit, which a pull request does not push and so does not build.

## Upgrades

The orchestrator rolls one replica at a time; sessions continue. Sandboxes are never upgraded in place: a session keeps its images, and a template change rolls the pool. Operators keep each profile and its template in step.
