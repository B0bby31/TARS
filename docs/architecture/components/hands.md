# Hands

The container in a [session sandbox](./session-sandbox.md) where repository code is changed and executed. It holds the repository token and is treated as untrusted.

**Today:** `internal/hands` is a Go MCP server in a hardened image with `git`, `gh`, `kubectl`, `helm`, `jq` and `ripgrep`, run as its own sandbox behind `sandbox-router`. The server and guardrails are reused unchanged.

## The container

- MCP server on port 8000, called by the Brain on `localhost`. Nothing outside the pod reaches it.
- Workspace mounted read-write at `/workspace`; the Brain mounts the same volume read-only.
- Starts with an empty workspace and no repository token, so one warm pool serves every workspace.
- Writes group-readable files, since the Brain reads them as another user.

## Preparing the workspace

**Today** Hands clones one configured repository at bootstrap, with `GH_TOKEN` from a mounted Secret.

Once a sandbox is claimed, the runner calls `prepare_workspace(repository, ref, branch)` on Hands, before the harness starts. Hands then:

1. Fetches the repository token for its session from the orchestrator, authenticating as its pod ([credentials](../security/credentials.md#repository-token)).
2. Clones the repository, checks out the ref and creates the branch.
3. Refuses any further call to the tool.

The runner makes this call, not the agent, so the agent can neither skip nor alter it. The token never passes through the Brain.

## Tools

| Tool | Available | Purpose |
| --- | --- | --- |
| `read_file`, `list_files`, `search_files` | Always | Kept for harnesses that cannot read natively. |
| `write_file`, `edit_file` | Not read-only | Create or change files. |
| `run_command` | Not read-only | Run a command in the workspace. |

A profile can narrow this with `hands.allowedTools`.

## Guardrails

Enforced in Hands, whatever the Brain sends:

- **Workspace confinement.** Every path must resolve inside the workspace.
- **`HANDS_READ_ONLY`.** Removes the mutating tools.
- **`PROTECTED_PATHS`.** Blocks `write_file` and `edit_file` on configured paths. Commands are not restricted, so sensitive profiles are also read-only.

## Planned additions

| Addition | Phase |
| --- | --- |
| Changed files in the result of mutating tools | After core |
| Workspace summary: changed files, diff, commits, branch | After core; see [open questions](../open-questions.md#2-workspace-changes-are-not-in-the-api) |
| [Artifact upload](#artifacts) | Artifacts |
| Graphical variant (`Xvfb`, `TigerVNC`) and PTY streaming | Live views |

## Artifacts

A Hands tool publishes a file as an artifact:

1. Hands asks the orchestrator's internal port for a presigned upload URL, authenticating as its pod, with the file's name, size and hash.
2. Hands uploads straight to object storage.
3. Hands confirms; the orchestrator records the artifact and emits `artifact.created`.

Bytes never pass through the orchestrator or the Brain. Sandboxes need egress to the object store, which for an in-cluster store means one more network rule.

## Limits

Hands has a repository token and internet egress, so a prompt-injected agent or a malicious dependency can exfiltrate the repository. The container boundary keeps model credentials out of reach; it does not prevent this. See [open questions](../open-questions.md#3-sandbox-egress).
