# 0008: The Brain reads the workspace natively

## Context

**Today** every file read is an MCP call to Hands. That costs a round trip per read, loses the harness's own search and context tooling, and makes the agent worse than the same harness run directly. Reading is the bulk of what an agent does, and it is not what the Brain/Hands split exists to prevent: executing repository code is.

## Decision

The `brain` container mounts the workspace **read-only**, and the harness uses its own read and search tools on it. Edits and all execution stay in Hands, over MCP.

In the Brain: no shell tool, no git, and no project-level harness configuration loaded from the workspace.

## Consequences

- Reads are fast and use the harness as designed.
- The workspace becomes a channel from Hands to the Brain. The harness must confine reads to the resolved workspace path ([the symlink path](../security/credentials.md#the-symlink-path)); tested per harness.
- Tool restrictions need finer control than today's single `disableLocalTools` switch.
- Edits remain MCP calls, so ACP carries no diffs for them.

## Editing stays in Hands

Making the mount writable would bypass `PROTECTED_PATHS` and read-only mode, which are enforced in Hands, and would let writes follow symlinks as reads can. Edits therefore stay on MCP for now.
