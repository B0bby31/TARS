# Open Questions

What the design does not settle, and which [phase](./implementation-plan.md) each affects.

| # | Question | Affects |
| --- | --- | --- |
| 1 | [Harness verification](#1-harness-verification) | Phase 3, then per harness |
| 2 | [Workspace changes are not in the API](#2-workspace-changes-are-not-in-the-api) | A specification gap |
| 3 | [Sandbox egress](#3-sandbox-egress) | Hardening |
| 4 | [User identity](#4-user-identity) | Multi-tenant use |
| 5 | [Specification gaps](#5-specification-gaps) | Nothing |

## 1. Harness verification

TARS supports two harnesses for now: `agy` and Claude. The table was checked on 2026-12-21 against their documentation and source. Claude is the first harness ([ADR 0011](./decisions/0011-claude-first-harness.md)) and has been [run locally](#run-locally); `agy` has not been run.

| Check | `agy` 1.5.30 | Claude (`claude-agent-acp` 0.118.1) |
| --- | --- | --- |
| ACP: prompt, cancel, permissions, `session/load` | Yes | Yes |
| Runs without shell or runtime | Single binary; startup needs untested | Yes: two glibc binaries, no Node |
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

Still to do, hands-on, per harness: start in the distroless image with a read-only root; confirm the model sees no write or execute tool; plant the symlink; plant hostile project configuration; confirm `session/load` replay; HTTP MCP servers with headers; thought chunks and plans from a real harness; a permission request.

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

- **Logs after the sandbox is gone.** `GET .../logs` has no stated behaviour once the execution environment is gone, and no `501`. TARS returns an empty snapshot.
- **Malformed parameters and bodies.** `openapi.yaml` documents `422` for `GET /sessions` and `POST /sessions` only. A bad `limit`, `cursor`, `afterSeq`, `Last-Event-ID`, `compact`, `cascade`, `tail` or `follow`, or a malformed `POST .../cancel` body, has no documented response. TARS answers `422 INVALID_INPUT` everywhere (`400` for unparseable JSON), following [api-spec.md §2.6](../api/api-spec.md).
- **Unknown profile.** §2.6 lists a missing profile under `404 NOT_FOUND`, but `POST /sessions` documents no `404`. TARS answers `422 INVALID_INPUT`.
- **A run with nothing new.** A request whose `messages` only repeats the history, with no `resume`, is not addressed. TARS answers `422 INVALID_INPUT`.
- **Unknown routes and methods.** The error table has no `405`. TARS answers `404 NOT_FOUND`.
- **`sessions: false`.** The flag exists, but no session endpoint documents `501`. TARS always reports `true`.

## Deferred

Decided, work postponed: native editing in the Brain ([ADR 0008](./decisions/0008-brain-reads-natively.md)); Meta-Orchestrator network hardening; `specVersion` in capabilities ([ADR 0006](./decisions/0006-api-versioning.md)); an A2A adapter; interactive live views; history editing.
