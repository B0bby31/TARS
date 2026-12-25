# Open Questions

What the design does not settle, and which [phase](./implementation-plan.md) each affects.

| # | Question | Affects |
| --- | --- | --- |
| 1 | [Harness verification](#1-harness-verification) | Phase 3, then per harness |
| 2 | [Workspace changes are not in the API](#2-workspace-changes-are-not-in-the-api) | A specification gap |
| 3 | [Sandbox egress](#3-sandbox-egress) | Hardening |
| 4 | [User identity](#4-user-identity) | Multi-tenant use |
| 5 | [Specification gaps](#5-specification-gaps) | Nothing |
| 6 | [What has not run on a cluster](#6-what-has-not-run-on-a-cluster) | Phase 4's done-when |

## 1. Harness verification

TARS supports two harnesses for now: `agy` and Claude. The table was checked on 2026-12-21 against their documentation and source. Claude is the first harness ([ADR 0011](./decisions/0011-claude-first-harness.md)) and has been [run locally](#run-locally); `agy` has run one turn [on a cluster](#on-a-cluster), from a seeded login.

| Check | `agy` 1.5.30 | Claude (`claude-agent-acp` 0.118.1) |
| --- | --- | --- |
| ACP: prompt, cancel, permissions, `session/load` | Yes | Yes |
| Runs without shell or runtime | Yes: one binary; starts in the image (1.6.1) | Yes: two glibc binaries, no Node |
| Read on, write and execute off | Yes, by deny rules | Yes: `tools: [Read, Grep, Glob]` |
| Ignores project configuration | **No documented switch** | Yes: `settingSources: []`, `strictMcpConfig` |
| Refuses symlinks out of the workspace | Undocumented for the workspace check | Yes: `blockReadsOutsideWorkingDirectories` checks the resolved path |
| HTTP MCP servers with headers in `session/new` | Yes | Yes |
| Session store in its own directory, so a volume can be mounted on it alone | Yes: `conversations/` | Yes: `projects/` |

What this means:

- **Claude fits the design as written.** It is the strongest candidate on paper.
- **`agy`, the current harness, has two gaps.** It must be 1.5.30 or later, since earlier versions ignored deny rules under ACP. And it loads rules, MCP server lists and hooks from `.agents/` in the workspace. Hooks need `sh` and so cannot run in the Brain image; whether a workspace MCP list is honoured under ACP is the first thing to test.
- **Hibernation works by mounting the harness-state volume on the session subdirectory only,** leaving the rest of `$HOME`, credentials included, on the `emptyDir`.

OpenCode and Codex were also checked and set aside: OpenCode does not resolve symlinks, and Codex has no native file reading and needs Node.

### Run locally

Claude (`claude-agent-acp` 0.118.1) on macOS on 2026-12-21, as a local process behind `tars-brain-runner relay`, with the developer's own login and default settings:

- A four-turn conversation completed: text, a native `Read` of a workspace file, a cancelled turn (`stopReason: cancelled` within a second of `session/cancel`), and a turn after the cancel that still had the context.
- `initialize` with no `fs` and no `terminal` is accepted. `session/new` takes an empty `mcpServers`.
- It reports usage on the prompt response, per turn. `usage_update` carries only the context size.
- It sends notifications outside ACP (`auth/status_update`, `quota/status_update`) that name the account. The bridge forwards only `session/update`, so none of it reaches a client.

In the image (`build/session-brain.Dockerfile`, linux/arm64, Docker): with a read-only root, no capabilities and no network, `claude-agent-acp` starts and answers `initialize`. No session was created there, for want of a credential in the container.

`agy` 1.6.1 in its image (`build/agy-brain.Dockerfile`, linux/arm64, Docker), under the same restrictions and without a login:

- `seed-home` builds the home, and `agy --settings <seeded file> acp --disable-telemetry` accepts those settings and answers `initialize`. Without the seeded file it exits.
- It advertises `loadSession`, HTTP MCP servers, and `_meta.antigravity.systemPrompt.append`; it offers Google OAuth, a Gemini API key and Agent Platform as ways to log in.
- `session/new`, sent under the string id TARS uses, is answered `-32000 Authentication required`. TARS's ACP link reports exactly that as the reason a session cannot start.
- Not known: whether `--settings` and the deny rules hold under ACP, and what `_meta` of `session/new` accepts.

### On a cluster

On 2026-12-24 a session on the chart's `agy` pool, its home seeded from an OAuth bundle, ran a turn end to end ([6](#6-what-has-not-run-on-a-cluster)). Seeded login files suffice: no ACP `authenticate` call was needed.

- The image is now pinned to `agy` 1.6.4, which has not run with a login.
- Whether `agy` confines reads against symlinks, and whether it honours configuration in the workspace, are still unverified.
- The Claude harness has not run on a cluster with a real credential.

Still to do, hands-on, per harness: a model turn in the image (Claude, and `agy` 1.6.4); confirm the model sees no write or execute tool with the profile's `sessionMeta`; plant the symlink; plant hostile project configuration; confirm `session/load` replay; HTTP MCP servers with headers; thought chunks and plans from a real harness; a permission request.

## 2. Workspace changes are not in the API

A client cannot ask what a session changed: no changed-files view, no diff, no commit or pull-request reference. This needs a specification revision. Additive candidates:

- A reserved activity type for file changes in the stream.
- A capability-gated `GET /v1/sessions/{sessionId}/changes`, plus commit and pull-request references on `Run`.

On TARS the data must originate in Hands and travel through tool results, since the orchestrator cannot ask Hands.

## 3. Sandbox egress

Sandboxes have `world:443` and a repository token, so the repository can be exfiltrated. A per-profile FQDN allowlist (registries, the git host, the model provider) would close most of it.

## 4. User identity

Authentication is one shared token, and clients choose `threadId`. Multi-tenant use needs an identity source (OIDC), ownership on sessions, and authorisation on every session-scoped endpoint, the fleet feed and the interrupt inbox.

## 5. Specification gaps

None blocks a phase. TARS's behaviour is stated for each.

- **`onIdle: "hibernate"` on a profile that cannot.** `501` is documented for a backend without hibernation, nothing for one where only some profiles hibernate. TARS answers `422 INVALID_INPUT`.
- **Logs after the sandbox is gone.** `GET .../logs` has no stated behaviour once the execution environment is gone, and no `501`. TARS returns an empty snapshot.
- **Malformed parameters and bodies.** `openapi.yaml` documents `422` for `GET /sessions` and `POST /sessions` only. A bad `limit`, `cursor`, `afterSeq`, `Last-Event-ID`, `compact`, `cascade`, `tail` or `follow`, or a malformed `POST .../cancel` body, has no documented response. TARS answers `422 INVALID_INPUT` everywhere (`400` for unparseable JSON), following [api-spec.md §2.6](../api/api-spec.md).
- **Unknown profile or workspace.** §2.6 lists a missing profile under `404 NOT_FOUND`, but `POST /sessions` documents no `404`. TARS answers `422 INVALID_INPUT` for both, and for a workspace on a profile that takes none.
- **Resume.** An unknown `interruptId` has no documented `404` on `POST /sessions`; TARS answers `422`. A resuming run that also adds messages is not addressed; TARS answers `422`, since the agent's turn is waiting and takes no prompt. A resume `payload` that does not match `responseSchema` is `422` as well.
- **Session trees.** The API has no way to create a child; children come from `/mcp` only. `?cascade` is specified for `POST .../close` alone; TARS also closes the children of a parent that ends by itself. `maxChildren` is read as a limit on open children, which is what `429 CONCURRENCY_LIMIT` suggests. Whether a profile lets a parent answer its children's interrupts is not in `Profile`.
- **Log stream format.** The SSE form of `GET .../logs` has no schema. TARS sends `event: log` with the line as a JSON string.
- **Workspace token.** `Workspace` has no field saying whether a repository is private. TARS exposes nothing about its token.
- **A run with nothing new.** A request whose `messages` only repeats the history, with no `resume`, is not addressed. TARS answers `422 INVALID_INPUT`.
- **Unknown routes and methods.** The error table has no `405`. TARS answers `404 NOT_FOUND`.
- **`sessions: false`.** The flag exists, but no session endpoint documents `501`. TARS always reports `true`.

## 6. What has not run on a cluster

Phase 4 was built without a cluster. Tested: the runtime against fake Kubernetes clients, with a real relay and harness process attaching warm, being claimed, preparing a workspace and being released; Hands' clone against a local repository; the manifests against the runtime's constants; both kustomizations render.

On 2026-12-24 the chart (0.1.0, images tagged `pr-21`) was installed on a cluster with agent-sandbox v1.0.14 and Cilium, under runc. A session on the `agy` pool ran a turn end to end, once the sandbox templates' network policy was set ([ADR 0018](./decisions/0018-sandbox-network-policy-management.md)); until then sessions hung.

Not done, and most of it is in phase 4's "done when" and "verify first":

- That run did not cover Kata, the chart's Cilium policies (`networkPolicies.enabled` was off), live views, artifacts, hibernation, the Claude harness with a real credential, or pushing a branch from a session.
- `deploy/` has been applied nowhere, kind included. Two containers sharing a volume and `localhost` under Kata, and projected tokens with audiences under Pod Security `restricted`, are assumed from documentation.
- Pod identity as it is checked since that run (the pod's UID in the token review, the `Sandbox` as the pod's controlling owner) has run against fake clients only.
- `agent-sandbox` behaviour is assumed from its API types: that a claim's `status.sandbox.name` names the bound `Sandbox`, that the pod is owned by that `Sandbox`, and that a warm pod keeps running when claimed.
- The kind end-to-end run, the container-separation and symlink security tests, and conformance against a cluster.
- The Cilium policies, in `deploy/networkpolicies/` and in the chart. `ingress: [{}]` as a deny-all is from Cilium's documentation.
- Clone time for a real repository.
- Since cutover the kind environment (`hack/e2e/`, `deploy/e2e/app/`) and its smoke test are rewritten for sessions and have not been run.
- Two replicas (phase 7): the rolling update, relays re-attaching through the Service, the `Lease` against a real API server, and the chart values for `strategy`, `terminationGracePeriodSeconds` and `POD_NAME`. A real harness has not been sent string JSON-RPC ids.
- Artifacts (phase 9): the upload from a sandbox through the network policy, the optional `tars-artifact-store` Secret in the release, and any store other than SeaweedFS. Objects are never deleted by TARS: pruning a session removes its rows, and the bucket needs a lifecycle rule. An upload that is begun and never confirmed stays pending and counts towards the session's 200.
- Live views (phase 10): the sandbox router between proxy and sandbox (its header contract and WebSocket support are from its README at v1.0.14, and it must be allowed to reach sandboxes on `8001`), the per-sandbox DNS name, `Xvnc` under Kata, the ingress controller's namespace in the proxy's policy, and a browser client.
- Hibernation (phase 11): that `operatingMode` may be patched on a claimed `Sandbox` and that the controller starts a new pod on the same volume claims; warm pools of templates with volume claim templates; `fsGroup` on those volumes; the mount on `~/.claude/projects` (a new filesystem's `lost+found` sits beside the sessions); and `session/load` with a real harness, whose replay has not been seen. If a replica dies between marking a session hibernated and suspending it, the pod stays for up to 30 s more.
- The `lead` sandbox (phase 6): a Brain-only pod reaching `/mcp` on the API's port, and a real harness accepting an HTTP MCP server with an `Authorization` header from `session/new`.

## Deferred

Decided, work postponed: native editing in the Brain ([ADR 0008](./decisions/0008-brain-reads-natively.md)); Meta-Orchestrator network hardening; `specVersion` in capabilities ([ADR 0006](./decisions/0006-api-versioning.md)); an A2A adapter; interactive live views; history editing.
