# 0013: The workspace is prepared over plain HTTP

## Context

The runner has to tell Hands which repository to clone before the harness starts. An MCP tool for it would be listed to the agent with every other Hands tool, and the runner would need an MCP client.

## Decision

Hands serves `POST /prepare` beside its MCP endpoint. The runner posts the session's repository, ref and branch there, always, even when there is none. The first request seals the endpoint: repeating it is a no-op, anything else is refused.

## Consequences

- The agent is never offered the operation, and cannot repeat it with another repository through `run_command` either.
- The runner stays free of MCP; the relay still parses nothing but frames.
- A sandbox whose preparation failed stays sealed. It is not reused; the session fails and its claim is deleted.
