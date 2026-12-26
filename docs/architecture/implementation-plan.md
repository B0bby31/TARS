# Implementation Plan

How TARS is rebuilt against [`api-spec.md`](../api/api-spec.md) ([ADR 0010](./decisions/0010-contract-first-rebuild.md)).

## Principles

1. **The contract is the definition of done.** A phase ends when its conformance scope passes. The suite is built first.
2. **Every phase is shippable.** Unbuilt features advertise `false` and answer `501 CAPABILITY_UNSUPPORTED`.
3. **Hard properties first, on the cheapest substrate.** Ordering, replay and idempotency are proven against a fake agent before Kubernetes is involved.
4. **Multi-replica from the first schema.** Commands and events go through PostgreSQL even while one replica runs.
5. **Parity early.** The existing implementation stays the working system until the rebuild can run a one-shot task end to end.

## Phases

```mermaid
flowchart LR
    P0["0 Foundations"] --> P1["1 Contract core"] --> P2["2 Durable store"] --> P3["3 ACP bridge"] --> P4["4 Kubernetes runtime"]
    P4 --> P5["5 Interrupts"] --> P8["8 Cutover"]
    P4 --> P6["6 Session trees"] --> P8
    P4 --> P7["7 Multi-replica"] --> P8
    P8 --> P9["9 Artifacts"]
    P8 --> P10["10 Live views"]
    P8 --> P11["11 Hibernation"]
    P8 --> P12["12 Second harness"]
```

| # | Phase | Outcome | Size |
| --- | --- | --- | --- |
| 0 | Foundations | Generated types, conformance suite, fake harness, CI. | M |
| 1 | Contract core, in memory | A stock AG-UI client holds a multi-turn conversation with a fake agent. | L |
| 2 | Durable store and replay | Sessions survive restarts; clients resume by cursor without gap or repeat. | L |
| 3 | ACP bridge, local | A real harness is driven through the relay on a workstation. | L |
| 4 | Kubernetes runtime | Sessions run in sandboxes; parity with today. | L |
| 5 | Interrupts | Approvals pause a run and are answered from any client. | M |
| 6 | Session trees and `/mcp` | Meta-Orchestrators spawn and supervise children. | M |
| 7 | Multi-replica hardening | Two or more replicas, proven under failure. | M |
| 8 | Cutover | The task API is removed. | S |
| 9 | Artifacts | Files from runs are listed and downloadable. | M |
| 10 | Live views | View-only screen and terminal streams. | L |
| 11 | Hibernation | Idle sessions release compute and wake on the next run. | S |
| 12 | Second harness | The other of `agy` and Claude. | M |

Sizes are relative. Phases 5 to 7 are independent of each other, as are 9 to 12.

### Capability flags

| Flag | Turns on in phase |
| --- | --- |
| `sessions` | 1 |
| `workspaces` | 4 |
| `interrupts` | 5 |
| `sessionTrees` | 6 |
| `artifacts` | 9 |
| `liveViews` (`vnc`, `terminal_pty`) | 10 |
| `hibernation` | 11 |
| `historyEditing` | Never in v1 |

## Phase 0: Foundations

**Build**

- Go types generated from `openapi.yaml` and the AG-UI schema, with a no-diff check.
- The [conformance suite](./operations/testing.md#conformance-suite), covering discovery and the error envelope.
- The [fake ACP harness](./operations/testing.md#fake-harness).
- The target package layout, beside the existing code.

**Done when** the suite runs against a stub and fails for the right reasons, and the fake harness completes a scripted exchange over pipes.

## Phase 1: Contract core, in memory

**Build**

- All session, run, message, event, cancel and close endpoints; `GET /v1/capabilities`, `/v1/profiles` (static), `/v1/events`.
- The conventions of [api-spec.md §2](../api/api-spec.md): errors, pagination, idempotency, `runId` replay and conflict.
- The [session engine](./components/orchestrator.md#session-engine) with its three clocks.
- A store interface with an in-memory implementation; an in-process scripted agent.
- Message-prefix validation and `409 HISTORY_MISMATCH`.

**Done when**

- An unmodified `@ag-ui/client` `HttpAgent` completes a multi-turn conversation.
- Conformance passes for this scope.
- Every stream ends with a terminal event, including cancelled-while-queued and expired sessions.

## Phase 2: Durable store and replay

**Build**

- The [schema](./data/data-model.md), as a fresh migration series.
- [Commit-ordered sequence numbers](./data/events-and-replay.md#sequence-numbers), write batching, the replay-to-live hand-off, compaction, `410 CURSOR_EXPIRED`.
- Wake-ups through a dedicated notifier, with re-query and polling as backstops.
- The `session_commands` queue, used even with one process.
- Persisted idempotency keys; retention pruning.

**Done when**

- A client reconnecting after the server is killed mid-stream receives every remaining event exactly once.
- A many-writer test finds no skipped or reordered sequence number.
- Two processes on one database serve a session when the client talks to one and the agent runs in the other.

## Phase 3: ACP bridge, local

**Build**

- An ACP client and the [translator](./protocols/acp-bridge.md#translating-updates), with golden-file tests.
- Message bridging: only new content is forwarded.
- `tars-brain-runner relay`, the envelope and the attach listener, as local processes.
- Cancellation with a grace period.

**Done when**

- The fake harness behind the relay passes the conformance scope of phases 1 and 2.
- A real harness completes a multi-turn conversation locally.

**Decided:** Claude is the first harness ([ADR 0011](./decisions/0011-claude-first-harness.md)). What its hands-on run covered and what is left is under [harness verification](./open-questions.md#run-locally).

## Phase 4: Kubernetes runtime

**Build**

- The [session sandbox](./components/session-sandbox.md): per-profile template and pool, `brain` and `hands` containers, Kata runtime class, dedicated node pool.
- One `SandboxClaim` per session; teardown on close; reconciliation.
- Relay attachment by pod identity, or the cold-start fallback.
- Native reads in the Brain, with finer-grained tool restrictions.
- [Network policies](./security/trust-boundaries.md#network-policy), including the default deny, and the internal port.
- Profiles from the `AgentProfile` informer, with `spec.limits`.
- `GET /v1/workspaces`; admission with concurrency caps; `GET .../logs` from [pod logs](./components/orchestrator.md#logs).
- [Structured results](./protocols/acp-bridge.md#structured-results) through the runner's `submit_result` tool.

**Done when**

- On kind, a session reads a file natively, edits it through Hands, pushes a branch, returns a structured result and releases its sandbox.
- The container separation and symlink [security tests](./operations/testing.md#security-tests) pass.
- Conformance passes against the cluster with `workspaces: true`.

**Verify first,** on a Kata cluster, before building on them:

- Two containers in a Kata pod share a volume and `localhost`.
- Each container can mount its own projected service account token with its own audience under Pod Security `restricted`, and a token review returns the pod's name.
- Clone time for a real repository at session start. If too slow, add a repository cache.

If pod identity fails, fall back to a cold start with a per-session Secret.

**Status:** built and tested without a cluster; `workspaces` is on when a workspaces file is configured. A chart install has run one `agy` session under runc; "done when" and "verify first" are still open: see [open question 6](./open-questions.md#6-what-has-not-run-on-a-cluster). The manifests are in `deploy/`.

## Phase 5: Interrupts

**Build**

- [Permission requests as interrupts](./protocols/acp-bridge.md#permissions-and-interrupts), resume, and buffering between runs.
- `GET /v1/interrupts`, `interrupt.created` and `interrupt.resolved`, expiry.

**Done when** conformance passes for the interrupt flow, including an answer from a client that did not start the run.

**Status:** done with the fake harness, in memory, on PostgreSQL across two replicas, and through relay processes. A permission request from a real harness has not been seen.

## Phase 6: Session trees and `/mcp`

**Build**

- Parent and depth on sessions; `GET .../tree`; list filters.
- The [control-plane MCP](./protocols/control-plane-mcp.md) tools and the per-session token.
- The per-profile setting that lets a parent answer its children's interrupts.

**Done when** a Meta-Orchestrator spawns two workers, waits for both and reports their results, and the guardrail tests pass.

**Status:** done with scripted agents: as local relay and harness processes for the delegation itself, in memory for the guardrails, on PostgreSQL across two replicas for the child count. Not run on a cluster or with a real harness.

## Phase 7: Multi-replica hardening

**Build**

- Relay buffering, acknowledgement, backpressure, reconnect.
- Attach fencing, command reclaim, translator hand-over.
- `Lease` leader election; graceful shutdown.

**Done when** the [chaos tests](./operations/testing.md#chaos-tests) pass repeatedly with two replicas.

**Status:** done as Go tests with scripted agents: two replicas on PostgreSQL, relays as local processes, a fake Kubernetes API. Not run on a cluster; the release's two replicas and rolling update are rendered, not applied.

## Phase 8: Cutover

Remove the task handlers, engine, store, migrations and `fake-agy`. Rename configuration. Regenerate the root `README.md`.

**Status:** done. `internal/orchestrator`, `internal/taskstore`, `internal/fakeagy`, `cmd/fake-agy` and the runner's `run` are gone, `TARS_MODE` with them. The session manifests are the only ones in `deploy/`. Configuration is `TARS_`-prefixed ([deployment](./operations/deployment.md#orchestrator-configuration)). The kind scripts and smoke test are rewritten and not run. `.github/workflows/containers.yml` could not be changed in this work: it still builds `agy-brain` and no `session-brain` image.

## Phase 9: Artifacts

**Build:** object storage, artifact endpoints, [presigned uploads from Hands](./components/hands.md#artifacts), presigned downloads, `artifact.created`.

**Status:** done as Go tests: Hands' publisher against the orchestrator and an S3-compatible store (SeaweedFS locally, a stand-in in CI), with the signing checked against AWS's documented example. Not run on a cluster, with a real harness calling the tool, or against Amazon S3. See [open questions](./open-questions.md#6-what-has-not-run-on-a-cluster).

## Phase 10: Live views

**Build:** [`tars-stream-proxy`](./components/stream-proxy.md), viewer tokens, a graphical Hands variant, PTY streaming, view registration.

**Done when** a browser watches a desktop and a terminal, and injected input is shown not to reach the sandbox.

**Status:** built, and "done when" met without a browser. In Go tests a client watches a terminal and a screen through the proxy and its input does not arrive. As containers, a test client watched a real `Xvnc` desktop through `tars-stream-proxy`; keys typed through the proxy did not reach a terminal on that desktop, and the same keys sent to the sandbox directly did. Not done: noVNC or xterm.js in a browser, the sandbox router in between, a cluster. Decisions in [ADR 0015](./decisions/0015-live-views.md).

## Phase 11: Hibernation

**Build:** volume claim templates for the workspace and harness state; suspend and resume; wake through `session/load` with replay suppressed.

**Done when** a hibernated session resumes with its conversation intact and no duplicated history.

The harness-state volume is mounted on the session subdirectory only, so credentials never reach it ([question 1](./open-questions.md#1-harness-verification)).

**Status:** built, and "done when" met with the scripted harness. In Go tests a session hibernates, its relay and harness processes end, and the processes that come next load the conversation from what the harness kept on disk; the event log has every event once, and the workspace is as it was left. Suspend and resume against Kubernetes are tested with a fake client only. Not done: a cluster, and `session/load` with a real harness. Decisions in [ADR 0016](./decisions/0016-hibernation.md); manifests in `deploy/hibernation/`.

## Phase 12: Second harness

**Build:** the image for whichever of `agy` and Claude phase 3 did not target, passing [harness verification](./open-questions.md#1-harness-verification). Multiple repositories.

**Status:** the `agy` image is built; harness verification is **not passed**: one turn ran on a cluster from a seeded login, and the remaining checks have not been made. Done: `build/agy-brain.Dockerfile` is a session Brain (`agy`, pinned to 1.6.4, behind the relay), `seed-home` and `pkg/contract` are cut down to what a session needs, and `deploy/agy/` has its pool and profile ([ADR 0017](./decisions/0017-agy-session-harness.md)). Run in the image (1.6.1) with a read-only root, no capabilities and no network: `seed-home`, then `agy acp` on the seeded settings, which answers `initialize` and refuses `session/new` with "Authentication required"; TARS's ACP link gets the same from the binary. Multiple repositories needed no new code: a session works in one repository out of many, each with its own token Secret, which is now tested.

## What is reused

| Existing code | Disposition |
| --- | --- |
| `internal/hands`, `cmd/tars-hands` | Keep. |
| `pkg/apis/tars/v1alpha1`, `deploy/crds` | Keep; add `spec.limits`. |
| `internal/skillpack`, `cmd/tars-skillpack`, `skills/` | Keep. |
| `internal/mcpserver` | Keep. |
| `pkg/contract` | Cut down to tool restrictions, policy and skills, read by `seed-home` for the `agy` harness. The output schema reaches the result tool from the profile snapshot instead. |
| `cmd/tars-brain-runner` | `seed-home`, `auth`, `relay` and `result-tool`. `run` is removed. |
| `internal/orchestrator`, `internal/taskstore` | Removed; replaced by `internal/engine`, `internal/httpapi`, `internal/store`, `internal/runtime/kube` and `internal/controlmcp`. |
| `internal/fakeagy`, `cmd/fake-agy` | Removed; replaced by `internal/fakeharness`. |
| `deploy/`, `hack/e2e/`, `test/e2e/`, `build/` | Keep; extend. |

## Target code layout

| Package | Contents |
| --- | --- |
| `pkg/api`, `pkg/agui` | Generated types. |
| `internal/acp` | ACP client. |
| `internal/bridge` | Translator, message bridging, interrupt mapping. |
| `internal/engine` | State machines, clocks, admission. |
| `internal/store` | Interface; `memory` and `postgres`. |
| `internal/stream` | Replay, live follow, compaction, SSE. |
| `internal/relay` | Attach listener and envelope, shared with the runner. |
| `internal/runtime` | Sandbox templates, pools, claims, suspend and resume. |
| `internal/httpapi` | Handlers and conventions. |
| `internal/controlmcp` | `/mcp` tools. |
| `test/conformance`, `test/e2e` | Contract suite; cluster tests. |

## Risks

| Risk | Mitigation |
| --- | --- |
| A harness's ACP mode is incomplete or needs a shell | Both implement ACP on paper. Run the hands-on tests in phase 3. There is no non-ACP fallback. |
| A harness follows a symlink out of the workspace | Per-harness test gates enabling it. |
| Guest-kernel escape from `hands` | Accepted ([ADR 0003](./decisions/0003-session-sandbox.md)). |
| Pod-identity attachment does not work as assumed | Cold start with a per-session Secret. |
| Interrupt mapping has unseen cases | Adversarial fake-harness scripts; recorded transcripts. |
| Event volume in PostgreSQL | Batching and retention; measure in phase 4. |
| Agent quality with edits on MCP | Reads are native. Revisit native editing if quality suffers. |
| Network policies are untested on kind | Cilium tier; default deny; manual review until then. |
| The spec has a gap | Additive revisions ([ADR 0006](./decisions/0006-api-versioning.md)); recorded in [open questions](./open-questions.md). |
