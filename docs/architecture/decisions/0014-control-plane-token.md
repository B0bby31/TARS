# 0014: The control-plane token names its session

## Context

`/mcp` must attribute every call to one parent session, on any replica, without shared memory between replicas and without a secret all replicas hold. MCP's streamable HTTP can keep a session per client, which would pin an agent to the replica that answered first.

## Decision

The token is the session's id followed by 256 random bits. The orchestrator looks the session up by the id and compares the SHA-256 of the whole token with the one on the session row. It is minted when a replica sets the agent up, replaced on the next setup and cleared when the session ends. A replica that takes over a harness another replica was still setting up opens a new ACP session with a new token; the one the abandoned ACP session was given matches nothing any more.

`/mcp` runs stateless: each request is authenticated by itself, and the caller's rights are read from the session row and its profile snapshot every time.

## Consequences

- No signing key to distribute or rotate, and no index on token hashes.
- Revocation is immediate: closing the session clears the hash.
- The session id is readable in the token. It is not a secret; the agent's own sandbox is named after it.
- A wait holds one HTTP request open on one replica. If that replica goes away the tool call fails and the agent calls again.
