# End-to-End Test Plan (kind)

Status: **Phase 0 done, Phase 1 in progress.** `fake-agy` and the prerequisite fixes found in review are complete; the other phases are proposed.

## Goal

Run one automated suite that creates a kind cluster, deploys the whole TARS stack with
the manifests we actually ship, and checks that tasks behave correctly from the API down
to the Hands sandbox. It runs on every PR, needs no secrets, and the same commands work
on a laptop.

## Decisions

| Topic | Decision |
|---|---|
| Model | **`fake-agy`**, a scripted stand-in for `agy`. Every other component is real. |
| Deploy | **Flux** applies the real `HelmRelease`, plus a small e2e kustomize overlay. |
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

### Phase 1: cluster bootstrap (`make e2e-up`)
- [x] `fake-agy` and the `agy-brain` `e2e` image target
- [ ] `test/e2e/kind.yaml`:
  - a single-node cluster
  - enables `OwnerReferencesPermissionEnforcement` through `kubeadmConfigPatches`, so the e2e run catches RBAC gaps that stricter clusters would (kind leaves it off by default)
  - optional `extraPortMappings` for the API
- [ ] `hack/e2e/up.sh`:
  - builds `ghcr.io/b0bby31/tars/{tars-orchestrator,tars-hands,agy-brain}:e2e` (`agy-brain` with `--target e2e`), then runs `kind load docker-image`
  - runs `flux install`
  - installs the agent-sandbox controller, extensions and router, pinned to the SDK version in `go.mod` (`v1.0.14`)
  - installs the CloudNativePG operator and a `Cluster` named `tars-pg`, matching the label the network policies use
- [ ] `make e2e-up`, `make e2e-test` and `make e2e-down`. `E2E_KEEP=1` keeps the cluster for debugging.

### Phase 2: e2e deploy overlay (`deploy/e2e/`)
- [ ] Two Flux `Kustomization`s:
  - `tars-crds` applies `deploy/crds/`
  - `tars-e2e` `dependsOn` it and applies everything else, so `AgentProfile` objects in `deploy/profiles/` are never applied before their CRD exists
  - `networkpolicies/` is left out
- [ ] An `OCIRepository` named `bjw-s-app-template` (pinned chart version), which `chartRef` needs and this repo doesn't define
- [ ] Patches:
  - images: `repository` stays `ghcr.io/b0bby31/tars/...` and `tag` becomes `e2e` (with `:latest`, Kubernetes would always pull from the registry)
  - `BRAIN_IMAGE=ghcr.io/b0bby31/tars/agy-brain:e2e`
  - `POLL_INTERVAL_SECONDS=0.5` and `TASK_TIMEOUT_SECONDS=30`. 30s is the minimum the config and `POST /v1/tasks` accept, so timeout tests use `timeout_seconds: 30` plus a longer `sleep`.
  - `MAX_CONCURRENT_TASKS=2`
- [ ] Secrets:
  - `tars-orchestrator-secrets`: `DATABASE_URL` from the CNPG app secret and a random `TARS_API_TOKEN`
  - `agy-oauth-bundle` with **`data: {}`**. A 0-byte `oauth-seed.tar.gz` key would make `seed-home` fail in `gzip.NewReader` with `io.EOF`.
  - an **empty `agy-sandbox-creds`** Secret. `agy-cluster-dev-template` uses it in `envFrom` without `optional: true`, so without it every warm-pool pod hangs in `CreateContainerConfigError`. `tars-hands` already skips `gh auth setup-git` when `GH_TOKEN` is empty.
- [ ] An in-cluster git server: a `git daemon` pod with `receive-pack` enabled, serving a fixture repo from `test/e2e/testdata/repo`. `REPO_URL` is patched on the `SandboxTemplate`. Pushes let tests check Hands' changes after the workspace is gone.
- [ ] **PSA `restricted`:** the git server and the CNPG `tars-pg` pods must pass the namespaces' Pod Security level: non-root, `seccompProfile: RuntimeDefault`, all capabilities dropped. Label those namespaces explicitly rather than relying on defaults.
- [ ] A readiness gate: wait for HelmRelease Ready, orchestrator `/readyz` returning 200, and the warm pool reporting ready replicas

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
- **Router packaging:** check that the agent-sandbox release ships the router, and what its Service is called. `orchestrator.yaml` currently flags this with a comment.
- **RBAC:** the HelmRelease Role may be missing more verbs. Phase 2 will show this quickly, especially with `OwnerReferencesPermissionEnforcement` enabled in kind.
- **Architectures:** images are built natively (arm64 locally, amd64 in CI). Nothing may assume amd64.
- **Speed:** the operators and warm-pool readiness dominate setup time. Cache images, and reuse the cluster locally.
