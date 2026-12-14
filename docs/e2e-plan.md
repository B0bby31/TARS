# End-to-End Test Plan (kind)

Status: **Phase 1 in progress.** `fake-agy` is complete; the other phases are proposed.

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
  - It rejects any argv that differs from what `tars-brain-runner` passes.
  - It requires the `$HOME/.gemini/config/mcp_config.json` and `GEMINI.md` that
    `seed-home` writes.
  - It sends the `X-Sandbox-*` headers from `mcp_config.json`.
- It exits with 143 on SIGTERM. As the container's main process, it would otherwise
  ignore the signal, and Job deletion would wait out the grace period. It exits with 124
  when `--print-timeout` elapses.
- Unit tests drive the real Hands MCP handler behind a stand-in router that rejects
  requests without the routing headers.

## Phases

### Phase 1: cluster bootstrap (`make e2e-up`)
- [x] `fake-agy` and the `agy-brain` `e2e` image target
- [ ] `test/e2e/kind.yaml`: a single-node cluster, with optional `extraPortMappings` for the API
- [ ] `hack/e2e/up.sh`:
  - builds `tars-orchestrator:e2e`, `tars-hands:e2e` and `agy-brain:e2e`, then runs `kind load docker-image`
  - runs `flux install`
  - installs the agent-sandbox controller, extensions and router, pinned to the SDK version in `go.mod` (`v1.0.14`)
  - installs the CloudNativePG operator and a `Cluster` named `tars-pg`, matching the label the network policies use
- [ ] `make e2e-up`, `make e2e-test` and `make e2e-down`. `E2E_KEEP=1` keeps the cluster for debugging.

### Phase 2: e2e deploy overlay (`deploy/e2e/`)
- [ ] A kustomization that pulls in the existing `deploy/` files: CRDs, namespaces, limits, profiles, sandbox templates and the HelmRelease. It leaves out `networkpolicies/`.
- [ ] An `OCIRepository` named `bjw-s-app-template` (pinned chart version), which `chartRef` needs and this repo doesn't define
- [ ] Patches:
  - images set to `:e2e` (with `:latest`, Kubernetes would always pull from the registry)
  - `BRAIN_IMAGE=agy-brain:e2e`
  - `POLL_INTERVAL_SECONDS=0.5` and short timeouts
  - `MAX_CONCURRENT_TASKS=2`
- [ ] Secrets:
  - `tars-orchestrator-secrets`, with a generated `DATABASE_URL` from CNPG and a random `TARS_API_TOKEN`
  - a dummy `agy-oauth-bundle` (`seed-home` accepts an empty bundle)
  - no `agy-sandbox-creds` (no `GH_TOKEN`)
- [ ] An in-cluster git server (a `git daemon` pod serving a fixture repo from `test/e2e/testdata/repo`), with `REPO_URL` patched on the `SandboxTemplate`
- [ ] A readiness gate: wait for HelmRelease Ready, orchestrator `/readyz` returning 200, and the warm pool reporting ready replicas

### Phase 3: Go e2e suite (`test/e2e`, `//go:build e2e`)
A client-go port-forward to the orchestrator Service, a small typed API client, and
helpers such as `submit(script)`, `waitStatus` and `assertNoLeakedResources(taskID)`.

| # | Scenario | Asserts |
|---|---|---|
| 1 | Health and auth | `/healthz`, `/readyz` and `/metrics` respond; `/v1/*` without a token returns 401 |
| 2 | Happy path | Succeeded; `result_json` matches; a file `fake-agy` wrote exists in the Hands workspace; Job, ConfigMap and SandboxClaim are deleted |
| 3 | Brain failure | Exit 1 ends as Failed with the logs archived |
| 4 | Cancel mid-run | Cancelled within a few seconds; nothing left behind |
| 5 | Timeout | TimedOut, measured from `running_at` and not counting the Hands-claim wait |
| 6 | SSE follow from submit | `log` events include the script's lines, then `done` |
| 7 | Orchestrator restart mid-task | Delete the pod while a task sleeps; the task still finishes correctly |
| 8 | Hostile output | NUL, `\r` and invalid UTF-8 in the logs: the task reaches a final state, SSE framing stays intact, and the archived logs are clean |
| 9 | Concurrency | More tasks than `MAX_CONCURRENT_TASKS` with a warm pool of 1: all finish and the limit is respected |
| 10 | Isolation basics | The Hands pod has no service-account token; the Brain pod runs as non-root with a read-only root filesystem |
| 11 | Contract drift | `fake-agy` fails loudly if the runner's argv, the seeded home or the routing headers change |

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
- **RBAC:** the HelmRelease Role may be missing verbs the orchestrator needs. Phase 2 will show this quickly.
- **Architectures:** images are built natively (arm64 locally, amd64 in CI). Nothing may assume amd64.
- **Speed:** the operators and warm-pool readiness dominate setup time. Cache images, and reuse the cluster locally.
