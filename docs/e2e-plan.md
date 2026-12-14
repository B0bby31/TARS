# End-to-End Test Plan (kind)

Status: **Phases 0–2 done**, verified on kind: `make e2e-up` followed by `make e2e-smoke` passes. Phases 3–4 are proposed.

## Goal

Run one automated suite that creates a kind cluster, deploys the whole TARS stack with
the manifests we actually ship, and checks that tasks behave correctly from the API down
to the Hands sandbox. It runs on every PR, needs no secrets, and the same commands work
on a laptop.

## Decisions

| Topic | Decision |
|---|---|
| Model | **`fake-agy`**, a scripted stand-in for `agy`. Every other component is real. |
| Deploy | **Flux's helm-controller** reconciles the real `HelmRelease`. `kubectl` applies the e2e kustomize overlay in three passes (CRDs, infra, app), so the cluster runs the working tree's manifests without a git or OCI source. |
| Network policy | **Not covered yet.** kind's default CNI does not enforce `CiliumNetworkPolicy`. A Cilium tier can come later. |
| Real model | A **manual smoke test** with the real `agy` image and OAuth bundle. It is not part of CI. |
| Harness | Make targets manage the cluster's lifecycle. Go tests (`//go:build e2e`) make the assertions against a cluster that already exists. |

"Hermetic" here means no secrets and no LLM. CI still needs internet access to pull
upstream images and charts.

## Architecture under test

```
 go test (e2e) ──HTTP──▶ tars-orchestrator ──▶ PostgreSQL (CNPG tars-pg)
                           │  creates
                           ├──▶ SandboxClaim ──▶ agent-sandbox ──▶ tars-hands pod (warm pool)
                           └──▶ Job + task-cfg CM ──▶ agy-brain:e2e pod
                                                       seed-home (real)
                                                       tars-brain-runner run (real)
                                                       └─ exec agy = fake-agy
                                                            └─MCP─▶ sandbox-router ──▶ tars-hands
                                                                                      └─ clones from in-cluster git server
```

## fake-agy (done, in this PR)

- `internal/fakeagy` and `cmd/fake-agy`. The image is built with
  `docker build -f build/agy-brain.Dockerfile --target e2e`.
- Tests embed a script in the task prompt with `fakeagy.Script{...}.Prompt()`, which
  produces a `fake-agy-script:<base64url JSON>` token. The token survives
  `BuildTaskInstruction` wrapping the prompt.
- Script steps: `log`, `raw` (arbitrary bytes, such as NUL, `\r` or invalid UTF-8),
  `sleep`, `call` (an MCP tool, with `expect_error`, `expect_contains` and `print`) and
  `list_tools`. A script can also set a final `result` JSON and an `exit_code`.
- Strict about its inputs:
  - It rejects any argv that differs from what `tars-brain-runner` passes, in either
    direction: unknown flags are refused, and `-p`, `--settings` and
    `--disable-slash-commands` are required.
  - It requires everything `seed-home` writes: `mcp_config.json`, a non-empty
    `GEMINI.md`, the agy `settings.json`, and the read-only (0500) MCP cache directory.
  - It sends the `X-Sandbox-*` headers from `mcp_config.json`.
  - A `fake-agy-script:` marker that is present but empty or malformed is an error,
    never a silent fallback.
- `expect_error` is satisfied only by errors the server returns (a tool `isError`
  result or a standard JSON-RPC error code). Transport failures, such as a 502 from
  the router, always fail the step.
- It exits with 143 on SIGTERM. As the container's main process, it would otherwise
  ignore the signal, and Job deletion would wait out the grace period. It exits with 124
  when `--print-timeout` elapses. Cancellation is checked before every step and before
  the result, so it is never masked by the script's own exit code.
- Unit tests drive the real Hands MCP handler behind a stand-in router that rejects
  requests without the routing headers.

## Phases

### Phase 0: prerequisites found in review (done, in this PR)
- [x] **Timeout classification:** the harness enforces `AGY_PRINT_TIMEOUT` (equal to `timeout_seconds`) and exits non-zero before `activeDeadlineSeconds` (timeout + buffer) marks the Job. The reconciler now reports a pod or Job that fails after `running_at + timeout_seconds` as **TimedOut** instead of Failed.
- [x] **Concurrency cap:** `MAX_CONCURRENT_TASKS` used to bound only concurrent provisioning, because a worker is freed once its task is Running. Workers now wait until fewer than `MAX_CONCURRENT_TASKS` tasks are ClaimingHands or Running before admitting a Queued task.
- [x] **RBAC:** `update` on `batch/jobs/finalizers`, required when `OwnerReferencesPermissionEnforcement` is on, because `task-cfg` ConfigMaps set `blockOwnerDeletion` on their Job.

### Phase 1: cluster bootstrap (`make e2e-up`), done
- [x] `fake-agy` and the `agy-brain` `e2e` image target
- [x] `test/e2e/kind.yaml`: a single-node cluster with `OwnerReferencesPermissionEnforcement` enabled through `kubeadmConfigPatches`, so e2e catches RBAC gaps that stricter clusters would (kind leaves it off by default)
- [x] `hack/e2e/up.sh` (idempotent; reuses an existing cluster):
  - builds `ghcr.io/b0bby31/tars/{tars-orchestrator,tars-hands,agy-brain}:e2e` (`agy-brain` with `--target e2e`) and loads them into kind. `E2E_SKIP_BUILD=1` skips this.
  - after a rebuild, **recycles every pod running those images**: the orchestrator and the git server are restarted, and the warm-pool `Sandbox` objects are deleted so the pool recreates them, because they keep their pod spec otherwise. The orchestrator is also restarted if the API token changed.
  - readiness gates: the HelmRelease's `observedGeneration` matches its `generation` with `Ready=True` (so a stale Ready from a previous spec doesn't count), and the warm pool reports `readyReplicas >= 1`.
  - the kind node image is pinned (`kindest/node:v1.37.0`, the kind `v0.33.0` default), and the API token is written without a trailing newline and with mode `0600`.
  - installs Flux, agent-sandbox (controller and extensions) and CloudNativePG from **pinned release manifests** with `kubectl`, so no particular `flux` CLI version is needed
  - installs the **Go sandbox-router** from `deploy/e2e/platform/sandbox-router`. The agent-sandbox release manifests don't include the router, so it comes from the same tag's `sandbox-router/deploy` with the `sandbox-router-go:v1.0.14` image and one replica.
- [x] `make e2e-up`, `e2e-smoke`, `e2e-diagnostics` and `e2e-down`. Everything uses a dedicated kubeconfig in `.e2e/`, never `~/.kube/config`.
- [x] `hack/e2e/smoke.sh`: one fake-agy task through the whole stack. It reads the fixture README (proving the clone), does a write/read round trip and checks `result_json`. The port-forward uses a free local port that kubectl picks, so a busy port can't route the test to another service, and a failed port-forward is reported with its log.

Pinned versions (in `hack/e2e/common.sh` and the overlay): Flux `v2.10.2`, agent-sandbox `v1.0.14` (matches `go.mod`; `up.sh` checks the router pin), CloudNativePG `1.31.0`, bjw-s `app-template` `5.4.0`, kind `v0.33.0`.

### Phase 2: e2e deploy overlay (`deploy/e2e/`), done
Rendered with `kubectl kustomize --load-restrictor LoadRestrictionsNone`, because the production manifests have no `kustomization.yaml` of their own. Applied in three passes:

1. **`crds/`**: `deploy/crds`, then wait for `Established`, so `AgentProfile` objects never arrive before their CRD.
2. **`infra/`**:
   - the production namespaces (PSA `restricted`)
   - a `tars-e2e` namespace (PSA `restricted`)
   - the CNPG `Cluster` `tars-pg` in `agent-orchestrator`, matching the network-policy selector
   - a writable **git server**: `git daemon` with `receive-pack`, reusing the `tars-hands` image (git, UID 1000, PSA-compliant), seeded from `infra/git-fixture/`

   Then `up.sh` writes `tars-orchestrator-secrets`: `DATABASE_URL` from CNPG's `tars-pg-app` and a random `TARS_API_TOKEN` (saved to `.e2e/api-token`).
3. **`app/`**:
   - the production limits, profiles, sandbox templates and HelmRelease
   - an `OCIRepository` named `bjw-s-app-template`
   - an empty `agy-oauth-bundle` (`data: {}`) and an empty `agy-sandbox-creds`
   - patches: HelmRelease image `tag: e2e`, `BRAIN_IMAGE`, `POLL_INTERVAL_SECONDS=0.5`, `MAX_CONCURRENT_TASKS=2`, short buffers. The SandboxTemplate gets image `:e2e` and `REPO_URL=git://tars-git.tars-e2e.svc.cluster.local:9418/fixture.git`, with JSON-patch `test` ops that fail the build if the production template's layout changes.

Readiness gate: HelmRelease Ready, orchestrator rollout, a Ready warm-pool Hands pod, and `/readyz` returning 200 through the API server's service proxy.

### Phase 3: Go e2e suite (`test/e2e`, `//go:build e2e`)
A client-go port-forward to the orchestrator Service, a small typed API client, and
helpers such as `submit(script)`, `waitStatus` and `assertNoLeakedResources(taskID)`.

The Hands workspace is an `emptyDir` that goes away when the task finishes and its
SandboxClaim is deleted. Scenarios therefore check workspace effects either **inside the
script** (`write_file`, then `read_file` with `expect_contains`) or **through the git
server** (the script commits and pushes, and the test inspects the fixture repo
afterwards). They never inspect the workspace after the task has finished.

| # | Scenario | Asserts |
|---|---|---|
| 1 | Health and auth | `/healthz`, `/readyz` and `/metrics` respond; `/v1/*` without a token returns 401 |
| 2 | Happy path | Succeeded; `result_json` matches. Inside the script: the cloned fixture repo is readable, and a written file reads back. Through git: the pushed branch exists on the git server. Job, ConfigMap and SandboxClaim are deleted. |
| 3 | Brain failure | Exit 1 ends as Failed with the logs archived |
| 4 | Cancel mid-run | Cancelled within a few seconds; nothing left behind |
| 5 | Cancel before running | Cancel while Queued (cluster at capacity) and while ClaimingHands: Cancelled, and no Job or SandboxClaim is left behind |
| 6 | Timeout | `timeout_seconds: 30` with a longer `sleep`: TimedOut (not Failed), measured from `running_at` and not counting the Hands-claim wait |
| 7 | Log snapshot | `GET /logs?tail=N` returns the last N lines, both while Running and from the archived logs once the task has finished |
| 8 | SSE follow from submit | `log` events include the script's lines, then `done` |
| 9 | Orchestrator restart mid-task | Delete the pod while a task sleeps; the task still finishes correctly. The test re-establishes its port-forward once the new pod is Ready. |
| 10 | Hostile output | NUL, `\r` and invalid UTF-8 in the logs: the task reaches a final state, SSE framing stays intact, and the archived logs are clean |
| 11 | Concurrency | Submit `MAX_CONCURRENT_TASKS + 2` sleeping tasks: never more than `MAX_CONCURRENT_TASKS` ClaimingHands or Running at once, and all eventually Succeeded |
| 12 | Isolation basics | Hands: `run_command` shows no service-account token mounted, and the PodSpec has `automountServiceAccountToken: false`. Brain: while its script sleeps, check the live PodSpec for non-root and a read-only root filesystem; both namespaces enforce PSA `restricted`. |

Contract drift (runner argv, the seeded home, routing headers) is not a separate
scenario. `fake-agy` fails loudly on any drift, so every scenario covers it, and the
`internal/fakeagy` unit tests pin the exact contract.

### Phase 4: CI
- [ ] An `e2e` job in `containers.yml`. It runs after `test`, in parallel with `build`.
  - It builds the three images with `load: true`, reusing the GHA cache scopes.
  - It runs `make e2e-up e2e-test`.
- [ ] On failure, upload diagnostics as an artifact: `kubectl get all -A`, events, all pod
  logs, the Flux status, and the orchestrator's `/metrics` snapshot.
- [ ] Target run time under 12 minutes; at first, mark the job required only after it has been stable for a week

### Later
- A Cilium tier (`disableDefaultCNI`) to check that `CiliumNetworkPolicy` is enforced: the Brain can't reach the API server, and Hands accepts traffic only from the router.
- A short guide for the manual real-`agy` smoke test.

## Risks and things to verify early
- **Router packaging (resolved):** the release doesn't ship the router. The Go router from the same tag is the recommended one. Its Service is `sandbox-router-svc:8080` in `agent-sandbox-system`, which matches the orchestrator default. It defaults to `--authz-mode=allow-all`. TARS sends no router credentials, so **production must not enable router auth** until the orchestrator supports it. Warm-pool sandboxes have no per-sandbox Service, so the router needs `--cache-enabled=true` (the upstream default) to reach claimed sandboxes.
- **Sandbox network defaults (found while bringing up e2e):** a `SandboxTemplate` without `networkPolicy` gets agent-sandbox's secure default:
  - ingress only from the router
  - egress only to public IPs (no private ranges)
  - `dnsPolicy: None` with **8.8.8.8 and 1.1.1.1**, so Hands can't resolve cluster names

  This is fine for production Hands cloning from GitHub, but it means Hands can never reach in-cluster services. The e2e template patch sets an explicit managed policy (router ingress; kube-dns, git server and public egress), which keeps a NetworkPolicy enforced and restores cluster DNS. Note that rebuilding a template doesn't change existing warm-pool `Sandbox` objects; delete them to pick up template changes.
- **Chart version:** production's `bjw-s-app-template` `OCIRepository` is defined outside this repo. e2e pins `5.4.0`; keep it aligned with production.
- **RBAC:** the HelmRelease Role may be missing more verbs. Phase 2 will show this quickly, especially with `OwnerReferencesPermissionEnforcement` enabled in kind.
- **Architectures:** images are built natively (arm64 locally, amd64 in CI). Nothing may assume amd64.
- **Speed:** the operators and warm-pool readiness dominate setup time. Cache images, and reuse the cluster locally.
