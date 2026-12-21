# End-to-end environment

A kind cluster that runs the shipped manifests through Flux, with a scripted harness in place of a model.

**Status:** rewritten for the session API at cutover and **not run since**. The task-API version of this environment passed on kind; this one has only been rendered and syntax-checked.

## Decisions

| | |
| --- | --- |
| Cluster | kind (`test/e2e/kind.yaml`), its own kubeconfig in `.e2e/`. |
| Deploy | Flux reconciles the real `HelmRelease`; `deploy/e2e/app/` patches the production manifests. |
| Model | The fake harness (`internal/fakeharness`), in the `e2e` target of `build/session-brain.Dockerfile`. Every other component is real. |
| Isolation | No Kata and no Cilium on kind: the runtime class, node selector and Cilium policies are left out. `agent-sandbox` network policies stand in. |
| Repository | An in-cluster git server serving `deploy/e2e/infra/git-fixture`, as the only workspace. |
| Real model | A manual smoke test with a real harness image and credential. Not part of CI. |

## Commands

| | |
| --- | --- |
| `make e2e-up` | Create or reuse the cluster; build and load the orchestrator, Hands and Brain images; install Flux, `agent-sandbox`, CloudNativePG; apply TARS; wait for a warm sandbox. `E2E_SKIP_BUILD=1` reuses images. |
| `make e2e-smoke` | One session: the fake harness reads the fixture README through Hands, writes a file and reads it back. Checks the event stream and that the session ends idle. |
| `make e2e-diagnostics` | Cluster state and logs to `.e2e/diagnostics`. |
| `make e2e-down` | Delete the cluster. |

## Not done

- A first run of all of the above.
- The conformance suite against the cluster: `CONFORMANCE_BASE_URL` and `CONFORMANCE_TOKEN` with `make conformance`.
- Chaos and security tests on kind ([testing](./architecture/operations/testing.md)).
- CI: `.github/workflows/containers.yml` builds no `session-brain` image and runs none of this.
- `sandbox-router` is still installed; nothing uses it until live views.
