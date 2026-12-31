# Session Sandbox

Every session that holds compute runs in one `agent-sandbox` `Sandbox`: one pod in its own Kata VM, in `agent-sandboxes`, with two containers ([ADR 0003](../decisions/0003-session-sandbox.md)).

**Today:** built (`internal/runtime/kube`, `deploy/sandboxes/`, `build/session-brain.Dockerfile`) and tested against fake Kubernetes clients with real relay and harness processes. On a cluster it has run one `agy` session from the chart, under runc; **it has not run under Kata** ([open question 6](../open-questions.md#6-what-has-not-run-on-a-cluster)).

**Target ([ADR 0019](../decisions/0019-harness-agnostic-profiles-and-runner.md)):** warm pools are harness-agnostic and shared across profiles and harnesses. They fix only the Hands shape, read-only mode, persistence, live views, and network policy labels. Model credential Secrets move out of `agent-sandboxes` into `agent-orchestrator`; the Brain fetches only the chosen harness's credential and the session's policy/skills bundle on claim. Persistent pools mount one neutral PVC (`/var/lib/tars/state`), and `tars-brain-runner` symlinks the chosen harness's session subdirectory into it.

## The pod

| Part | Mounted in | Purpose |
| --- | --- | --- |
| `seed-home` (init) | — | Builds the harness's `$HOME` from skill packs, for harnesses that need files there. Not used by the Claude image, which takes its credential from the `brain` container's environment. |
| [`brain`](./brain.md) | — | Runner and harness. Distroless, UID 65532. |
| [`hands`](./hands.md) | — | MCP tool server on port 8000. UID 1000. |
| Workspace | `brain` read-only, `hands` read-write | The repository. |
| Brain home, tmp (`emptyDir`) | `brain` | `$HOME` with credentials; `/tmp`. |
| Harness state | `brain` | Mounted on the harness's session subdirectory inside `$HOME`, for profiles that hibernate. Its parent directory is an `emptyDir` of its own, so the harness can write beside the mount. Credentials stay on the `emptyDir`. |
| Hands home, tmp (`emptyDir`) | `hands` | Git configuration, scratch. |
| Profile ConfigMap | `seed-home` | [Profile configuration](./brain.md#profile-configuration). |
| Pod-bound service account tokens | `brain`, `hands` | One each, with different audiences: relay attachment, and fetching the repository token. The account has no permissions. |

Pod-wide: Kata runtime class, non-root, shared `fsGroup`, default seccomp. Per container: no capabilities, no privilege escalation, read-only root filesystem.

## Shared and not shared

| Shared | Not shared |
| --- | --- |
| The workspace | Filesystems and all other mounts |
| Network namespace, `localhost`, network policy | Secrets |
| Guest kernel, lifetime, node | Processes, users, resource limits, restarts |

The left column is the trust cost of this design; see [trust boundaries](../security/trust-boundaries.md#brain-and-hands-in-one-pod).

## Lifecycle

1. **Warm.** A pool per profile keeps ready sandboxes with an **empty workspace**. The runner has attached to the orchestrator and waits.
2. **Claim.** On admission the orchestrator creates a `SandboxClaim`, which binds a warm sandbox or starts a cold one.
3. **Prepare.** The orchestrator sends the session's repository, ref and branch to the runner in the `start` frame; the runner has Hands [prepare the workspace](./hands.md#preparing-the-workspace).
4. **Start.** The runner starts the harness; the orchestrator performs the ACP handshake.
5. **Hibernate.** The orchestrator patches the bound `Sandbox` to `operatingMode: Suspended`, which terminates the pod and keeps the sandbox, its claim and its volume claims. Waking patches it back to `Running`: a new pod's relay attaches, Hands finds the workspace as it was left, and the harness loads its session.
6. **Close.** The claim is deleted; the sandbox and its volumes go with it. Nothing is reused.

`shutdownTime` expires the sandbox shortly after the session's lifetime limit; `shutdownPolicy: Delete` takes the claim with it.

**Volumes.** `emptyDir` is enough for sessions that never hibernate. Profiles that hibernate (`spec.sandbox.hibernate`) declare the workspace and harness state as volume claim templates, which survive suspension; `deploy/hibernation/` has one such pool and its profile, `resumable`. Every warm sandbox of that pool holds its claims.

### Warm pools

A warm pod exists before its session, and `agent-sandbox` forces a cold start if a claim injects environment or volumes. So:

- **Today:** one template and pool per profile, created by the operator; images, policy, skills and tool restrictions are fixed in the template. **Target ([ADR 0019](../decisions/0019-harness-agnostic-profiles-and-runner.md)):** one template and pool per Hands/runtime shape (worker, readonly, lead, desktop, resumable), shared across harness-agnostic `AgentProfile`s and all harnesses; policy, skills, and the chosen harness's credential are fetched on claim. A profile whose pool is missing is reported as not runnable.
- **Nothing session-specific is mounted,** including the repository and its token. The workspace is cloned after the claim; the prompt travels in ACP; a Meta-Orchestrator's `/mcp` token is passed in `session/new`.
- **Each container authenticates as its pod.** The orchestrator validates the service account token against the Kubernetes API and maps pod to claim to session.

The cost is that every session start includes a clone. Shallow or partial clones keep that short; a shared read-only repository cache is a later optimisation.

**Hand-off.** A warm pod's relay is connected to some replica before any session exists, and a different replica may admit the session and create the claim. So:

- A claim carries a hash of the session id as a label and the id itself as an annotation.
- The replica holding a pod's relay asks, every few seconds, whether that pod's sandbox is bound to a session's claim. When it is, it takes the session lock, increments `attach_generation`, sends `start` and begins claiming the session's commands.
- If no replica holds the relay at that moment, nothing is lost: when the relay next attaches, the orchestrator resolves pod → claim → session on the spot.
- A `starting` session whose relay never becomes owned hits the startup deadline and fails.

Pod identity is standard Kubernetes but **still untested here under Kata**. If it fails there, the fallback is a cold start with a per-session Secret, which is not built.

## Network

| Direction | Allowed |
| --- | --- |
| Ingress | The node on Hands' port `8000`, for its readiness probe; with live views, `sandbox-router` on the view port `8001`. |
| Egress | DNS, `world:443`, `tars-orchestrator` on the internal port. |

Who writes these rules is stated on every template ([ADR 0018](../decisions/0018-sandbox-network-policy-management.md)).

## Variants

| Session | Containers |
| --- | --- |
| Worker | `brain` + `hands` |
| Read-only profile | `brain` + `hands` with `HANDS_READ_ONLY`, which keeps no repository token after the fetch |
| Meta-Orchestrator | `brain` only (`tars-session-lead`, profile `lead`, `hands.provider: none`). Same namespace; the label `tars.io/control-plane: "true"` adds the orchestrator's public port for `/mcp` to its network policy. |

## Failures

| Event | Result |
| --- | --- |
| Harness or runner exits | `brain` restarts in place. The run ends with `RUN_ERROR`; the session rehydrates on its next run. |
| Hands server exits | `hands` restarts in place; the workspace is intact. |
| Pod evicted or node lost | Memory and `emptyDir` contents are lost; volume claims are kept. The run ends with `RUN_ERROR`. |
| Orchestrator replica restarts | The relay reconnects; nothing is lost. |
