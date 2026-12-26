# Hands

The container in a [session sandbox](./session-sandbox.md) where repository code is changed and executed. It holds the repository token and is treated as untrusted.

**Today:** `internal/hands` is a Go MCP server in a hardened image with `git`, `gh`, `kubectl`, `helm`, `jq` and `ripgrep`. The session templates run it with `HANDS_PREPARE=true`, as described below. Without that it still clones one configured repository at start, with `GH_TOKEN` from its environment; nothing deployed uses that.

## The container

- MCP server on port 8000, called by the Brain on `localhost`. Nothing outside the pod reaches it.
- Workspace mounted read-write at `/workspace`; the Brain mounts the same volume read-only.
- Starts with an empty workspace and no repository token, so one warm pool serves every workspace.
- Writes group-readable files (umask `002`, a shared `fsGroup`), since the Brain reads them as another user.

## Preparing the workspace

Once a sandbox is claimed, the runner posts `{repository, ref, branch}` to `/prepare` on Hands, before the harness starts. It is plain HTTP on the MCP port, not an MCP tool, so it is never among the tools an agent is offered. Hands then:

1. Fetches the repository token for its session from the orchestrator, authenticating as its pod ([credentials](../security/credentials.md#repository-token)). It asks again for up to two minutes while the orchestrator cannot give it yet.
2. Stores the token in git's credential store in its own home, for the repository's host only, fetches the ref and creates the branch. The workspace root is the repository. Read-only Hands deletes the stored token once the fetch is done.
3. Refuses any other request from then on. The same request again is answered without doing anything, so a restarted runner can repeat it.

The runner posts even when the session has no workspace, with an empty repository, which seals the endpoint all the same. Only `https` repositories are accepted (`HANDS_INSECURE_REPOSITORIES=true` adds `git://` and `http://` for tests, and no token is stored for those).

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

## Artifacts

`publish_artifact {path, name?, mime_type?}` keeps a workspace file. It is offered, on read-only Hands too, when `TARS_ARTIFACT_URL` is set:

1. Hands hashes the file and asks `POST /internal/artifacts` for a presigned upload, authenticating as its pod, with the name, type, size and SHA-256. The orchestrator records the artifact as pending.
2. Hands uploads straight to object storage. The URL is signed for that hash and that length, so the store rejects any other bytes.
3. Hands confirms at `POST /internal/artifacts/{artifactId}/complete`. The orchestrator checks the object's size in the store, and its SHA-256 where the store reports one, marks the artifact ready and emits `artifact.created`. Confirming twice changes nothing.

Either endpoint answers `503` with `Retry-After` when Hands' identity could not be checked just now: the tool call fails and can be made again. `401` is final.

The tool's result carries the artifact id and its download path, which is how an artifact is referenced from the run's events. Bytes never pass through the orchestrator or the Brain.

Hands is not trusted with what it announces: a name is a file name without path or control characters, a session keeps at most 200 artifacts of at most `TARS_ARTIFACT_MAX_BYTES` (1 GiB) each, and a session without a sandbox neither begins nor confirms one (`409 SESSION_CLOSED`). An upload not confirmed within an hour expires: it no longer counts towards the 200 and cannot be confirmed. On download only a short list of types (images other than SVG, PDF, plain text, MP4, WebM) is served inline; everything else is an attachment, and other `text/*` is served as `text/plain`, so HTML from a sandbox never renders from the store's origin.

Sandboxes need egress to the object store: `world:443` covers an external one, an in-cluster store needs one more network rule.

## Views

With `HANDS_VIEW_PORT` set, Hands serves what can be watched on a second port, as WebSockets for the [stream proxy](./stream-proxy.md):

- `/views/terminal_pty`: every `run_command` line and its output as it is produced, after a 256 KiB scrollback that starts at a whole line once older output has been dropped. A record, not a PTY ([ADR 0015](../decisions/0015-live-views.md)).
- `/views/vnc`, in the `hands-desktop` image with `HANDS_DESKTOP=true`: Hands keeps `Xvnc` and a window manager (`HANDS_DESKTOP_SESSION`, `openbox`) running at `HANDS_DESKTOP_GEOMETRY` (`1280x800`), sets `DISPLAY` for commands, and bridges the VNC port to the WebSocket. A desktop that does not come up holds nothing else up. The image adds Chromium.

The port authenticates nobody: the network policy admits only the sandbox router, and the proxy decides what a viewer may send.

## Limits

Hands has a repository token and internet egress, so a prompt-injected agent or a malicious dependency can exfiltrate the repository. The container boundary keeps model credentials out of reach; it does not prevent this. See [open questions](../open-questions.md#3-sandbox-egress).
