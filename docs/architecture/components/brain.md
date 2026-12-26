# Brain

The container in a [session sandbox](./session-sandbox.md) that runs the agent harness, holds the model credentials, and reads the workspace.

**Today:** `build/session-brain.Dockerfile` (`distroless/cc`, non-root, no shell): the runner as `relay`, plus Claude's two binaries or, for tests, the fake harness. The Claude image starts with a read-only root and no capabilities and answers `initialize`; a model turn in the image is unverified. `build/agy-brain.Dockerfile` is the same for `agy`, pinned to 1.6.4, which also needs its home seeded ([ADR 0017](../decisions/0017-agy-session-harness.md)). An earlier build ran a turn on a cluster from a seeded login; 1.6.4 has not run with a login ([open question 1](../open-questions.md#1-harness-verification)).

## Constraints

From [ADR 0007](../decisions/0007-distroless-brain.md):

- Distroless, non-root, read-only root filesystem, no shell, no package manager.
- Listens on nothing; Hands shares its `localhost`.
- No Kubernetes API permissions.

## `tars-brain-runner`

| Subcommand | Status | Purpose |
| --- | --- | --- |
| `seed-home` | Exists | For `agy`: build `$HOME` from the OAuth bundle and the profile's files, in an init container. Refuses `agy` older than 1.5.30. |
| `auth` | Exists | Operator bootstrap of the OAuth Secret. |
| `relay` | New | The long-lived ACP relay. |
| `result-tool` | New | A stdio MCP server offering `submit_result`, started by the harness ([structured results](../protocols/acp-bridge.md#structured-results)). |

**The relay** does not parse ACP beyond framing ([ADR 0004](../decisions/0004-outbound-relay.md)):

1. Dial the orchestrator's attach endpoint, authenticating as its pod. In a warm sandbox, wait.
2. On instruction, open the result tool's socket, then start the harness in ACP mode with the workspace as its working directory, in a process group of its own: what the harness started ends with it. The relay does not exit until the harness is reaped and its group killed, 3 s after its input is closed at the latest.
3. Forward messages both ways, numbering harness output.
4. Buffer unacknowledged output; when the buffer is full, stop reading the harness.
5. On disconnect, keep the harness running, reconnect, replay from the last acknowledged number.

Delivery rules: [high availability](../data/high-availability.md#relay).

## Profile configuration

ACP carries everything that belongs to a session: the working directory and MCP servers in `session/new`, the prompt in `session/prompt`. What is left is static, per profile, and specific to each harness, because ACP has no way to set it:

| Input | Becomes |
| --- | --- |
| Tool restrictions, policy | For Claude: `spec.brain.sessionMeta` of the profile, sent as `_meta` of `session/new` ([ADR 0012](../decisions/0012-harness-options-in-session-meta.md)): `claudeCode.options` with `tools: [Read, Grep, Glob]`, `settingSources: []`, `strictMcpConfig`, and the policy appended to the system prompt. For `agy`: `capabilities.json` and `POLICY.md` in a ConfigMap, rendered into its home by `seed-home`. |
| Model credential | Claude: an environment variable of the `brain` container, from a Secret only that container references. `agy`: an OAuth bundle only the `seed-home` init container mounts. |
| Skills | `agy` only: files copied from skill packs into `$HOME` by `seed-home`, as `skills.json` names them. No pool mounts a skill pack yet. |
| Output schema, if any | Passed to the result tool in its environment, from the session's profile snapshot. |

Per-harness knowledge lives in the profile's `sessionMeta`, the image and `seed-home`; the orchestrator has none.

## What runs where

From [ADR 0008](../decisions/0008-brain-reads-natively.md):

| In the Brain (harness's own tools) | In Hands (MCP) |
| --- | --- |
| Model loop, planning, sub-agents | Commands, tests, builds, installs |
| File read and search on the workspace | File edits, for now |
| Instruction files, read as text | Git, `gh`, `kubectl`, `helm` |
| Web search and fetch, if the profile allows | |

Rules in the Brain:

- **No project-level harness configuration** (hooks, settings, MCP lists) is loaded from the workspace.
- **No git** against the workspace; a hostile `.git/config` can run code.
- **No shell tool**, disabled explicitly as well as absent.
- **Reads stay inside the resolved workspace path.** Hands can plant a symlink aimed at the Brain's credentials; see [credentials](../security/credentials.md#the-symlink-path).

## Harnesses

| Harness | ACP entry point | Fit, from documentation and source |
| --- | --- | --- |
| `agy` | `agy --settings <file> acp`, 1.5.30 or later | Good, with two gaps to test: workspace configuration, symlinks. |
| Claude | `claude-agent-acp` plus `claude` | Fits as designed. |

Details and the remaining hands-on tests are in [open question 1](../open-questions.md#1-harness-verification). CI uses a scripted fake ([testing](../operations/testing.md#fake-harness)).
