# ACP Bridge

The orchestrator drives every harness through the Agent Client Protocol, acting as the ACP client ([ADR 0002](../decisions/0002-acp-harness-protocol.md)). This covers the transport and how ACP maps onto AG-UI runs.

**Today:** the client (`internal/acp`), the translator (`internal/bridge`), the link to the engine (`internal/acplink`), the relay (`internal/relay`, `tars-brain-runner relay`) and the attach listener (`internal/attach`) exist and run as local processes; pod identity, `start` preparing a repository and the result tool are built and tested without a cluster. Permission requests are interrupts.

## Transport

```text
tars-orchestrator (ACP client)
        ▲  outbound WebSocket to /internal/acp/attach
tars-brain-runner relay
        ▲  stdin / stdout, raw ACP JSON-RPC
harness in ACP mode
```

- The relay dials out; the orchestrator never connects into a sandbox ([ADR 0004](../decisions/0004-outbound-relay.md)).
- The attach endpoint is on the orchestrator's internal port, separate from `/v1/*` and `/mcp`.
- The relay authenticates as its pod ([credentials](../security/credentials.md#attach-credential)). The session is derived from that identity, not stated by the relay.
- All translation happens in the orchestrator. Brain images contain no AG-UI logic.
- A message from the harness that is not JSON-RPC 2.0 is answered with `-32700` or `-32600` and logged without its content.

**Envelope** around each ACP message, so delivery can be made reliable without touching the payload:

| Direction | Field | Meaning |
| --- | --- | --- |
| Brain → orchestrator | `seq`, `payload` | The relay's counter for harness output. |
| Brain → orchestrator | `seq`, `result` | A [structured result](#structured-results) handed in through `submit_result`. |
| Orchestrator → Brain | `ack` | Highest `seq` whose events are committed. |
| Orchestrator → Brain | `payload` | An ACP message for the harness. |
| Orchestrator → Brain | `start` | Sent once a warm sandbox is claimed: repository, ref and branch. The runner prepares the workspace, then starts the harness. |
| Both, on attach | `lastAckedSeq` | Where to resume. |

## Session setup

Nothing from the API client reaches these calls.

1. `initialize`, advertising **no** `fs` and no `terminal` client capabilities, with `clientInfo.version` always present. The harness reads the workspace itself; edits and commands go to Hands.
2. `session/new` with `cwd` set to the workspace and `mcpServers` from the profile (plus the `/mcp` token for a Meta-Orchestrator, and the result tool when the profile has an `outputSchema`). For a rehydrated session, `session/load` is tried first. Each attempt has a new JSON-RPC id ([high availability](../data/high-availability.md#relay)).

An HTTP or SSE server the harness's `mcpCapabilities` do not offer fails the setup. `authenticate` is never called: a harness comes with its login, and one that refuses `session/new` while offering ways to authenticate fails the session with that said.

## Runs and prompt turns

AG-UI sends the full `messages` history with every run; a live ACP session wants only the new content. The orchestrator keeps the canonical message list in PostgreSQL and validates each request against it by id and order. Content given as parts is checked per part variant: members the variant does not define are stripped before anything is stored, and a part of an unknown type, or a media part whose source is of an unknown type, is dropped.

| Case | Behaviour |
| --- | --- |
| Continuation | Forward only the new trailing user message(s) as `session/prompt`. |
| Resume of an interrupted run | No new prompt; answer the pending permission request(s). |
| Diverged history | `409 HISTORY_MISMATCH`. |
| Brain restarted, or waking from hibernation | Rehydrate, then continue. |

**Rehydration** uses `session/load`, or failing that a fresh ACP session seeded with the stored conversation ([ADR 0016](../decisions/0016-hibernation.md)).

- `session/load` is optional in ACP and reads the harness's own session store, which must therefore be on the harness-state volume. The ACP session id comes from the state the last link left on the session.
- On load the agent replays the whole conversation as `session/update`. The replay is discarded like any update outside a prompt turn, so the event log is not touched.
- If the harness lacks `loadSession` or refuses the load, it gets a new session, and the conversation's user and assistant text is put ahead of its first prompt, once: of a long conversation the newest 256 KiB. This is lossy: tool results and internal context are gone.
- Only waking from hibernation rehydrates today. A Brain that restarts in a running session still fails it ([high availability](../data/high-availability.md)).

## Translating updates

| ACP | AG-UI |
| --- | --- |
| Agent message chunks | `TEXT_MESSAGE_*` |
| Agent thought chunks | `REASONING_*` |
| `tool_call`, `tool_call_update` | `TOOL_CALL_START` / `ARGS` / `END` / `RESULT` |
| Plan | `ACTIVITY_SNAPSHOT` |
| Prompt response | `RUN_FINISHED` or `RUN_ERROR` |
| Usage, when reported | `Run.usage`, `Session.usage` |

Details ACP leaves open:

- **A tool call is published whole, once.** AG-UI arguments can only be appended to, while a harness may revise `rawInput`. `TOOL_CALL_START`, `TOOL_CALL_ARGS` and `TOOL_CALL_END` are emitted together once the arguments are final: when the harness fills the input in after announcing the call, when the call starts running with its input known, when it ends, when it gets a permission request of its own, or when the turn ends, whichever is first. Until then the call is not in the stream, so a tool call is never left open. An empty object is an input not yet known. Later revisions are dropped.
- **Tool names.** ACP has titles, not names. `toolCallName` is the harness's own name where it gives one, else the title.
- **Message ids** are the harness's when it names its chunks and has not used the id before; otherwise the orchestrator's.
- **Only text reaches a message.** Other content blocks in a chunk are dropped; in a tool result, a diff, an image, audio, a resource, a terminal or a session becomes a one-line note.
- **Stop reasons.** `end_turn` ends the run as `success`, `cancelled` as cancelled. `refusal`, `max_tokens`, `max_turn_requests` and any unknown reason end it as `RUN_ERROR`, as a JSON-RPC error does.
- **Usage** is read from `cumulativeUsage` in `usage_update`, the session's running total. Each turn is charged what it added, also across a total the harness starts again. After a successful `session/load` the total continues from what the previous link stored; a new session counts from zero. A harness that counts the turn itself on the prompt response, as `claude-agent-acp` does, is taken at its word instead; neither field is in ACP v1.

The translator tracks open messages, so it can close them in order on cancel, timeout or failure, and the tool calls announced but not yet published. That state is persisted with the events, so another replica can take over mid-message.

ACP can carry file diffs, but harnesses emit them only for their own edit tools. While edits are MCP calls to Hands, no diffs arrive ([open questions](../open-questions.md#2-workspace-changes-are-not-in-the-api)).

## Permissions and interrupts

`session/request_permission` becomes an AG-UI interrupt: the orchestrator holds the ACP request open, ends the run with `RUN_FINISHED (outcome: interrupt)`, and answers the request when the resuming run arrives.

- **One ACP turn spans several AG-UI runs.** `runTimeoutSeconds` applies per run.
- **Updates can arrive with no run open.** They are buffered and emitted at the start of the resuming run. Beyond 10,000 buffered events the turn is given up: the agent is told to stop and the resuming run ends with `RUN_ERROR` (`AGENT_ERROR`), since dropping some would leave events that do not add up.
- **The pending request exists only in harness memory.** So the sandbox stays up while `awaiting_interrupt` ([ADR 0009](../decisions/0009-no-hibernation-while-awaiting-interrupt.md)). The mapping from interrupt to JSON-RPC request id is stored, so any replica can answer.
- **Refused requests.** A permission request that is malformed or has no options is answered `-32602` and never becomes an interrupt.
- **Answers.** `responseSchema` is generated from the ACP `options`: the payload is `{ "optionId": "..." }`, and the options with their kinds are in the interrupt's `metadata`. A payload outside the schema is refused with `422` before anything reaches the harness.
- **Abandoning.** `cancelled` on any interrupt cancels the turn: `session/cancel`, then ACP's `cancelled` outcome for every open request. The resuming run ends `cancelled`, every interrupt it resumed is recorded as cancelled whatever was answered, and the session goes on. ACP has no way to decline an answer and continue. A resuming run cancelled while still queued gives the turn up the same way, and no other turn starts until the agent has stopped.
- **Before the question.** The request's own tool call is published first, and open text and reasoning are closed, so the interrupted run is complete by itself. Other announced calls are not published yet: each appears whole in the run its arguments arrive in. The call's result arrives in a later run.
- **Several questions.** Requests that arrive within one flush interval end the run together. One that arrives while the session already waits is held with the other output and ends the resuming run with a new interrupt.
- **Expiry.** `TARS_INTERRUPT_TTL_SECONDS` sets `expiresAt`; unset, an interrupt lasts as long as its session. A session that ends cancels its interrupts.
- **Usage** a harness reports per turn is split over the runs of that turn.

## Cancellation

| Run state | Behaviour |
| --- | --- |
| `queued` | Never reaches the Brain. `RUN_STARTED` then `RUN_FINISHED (cancelled)` are appended. |
| `running` | Send `session/cancel`, close open messages and tool calls, append `RUN_FINISHED (cancelled)`. After a grace period the run is closed regardless and late updates are dropped. |

A run that times out is ended the same way, with `RUN_ERROR (RUN_TIMEOUT)`. In both cases the next run waits until the harness has ended its old turn; a harness that never does puts the session into `error`.

`POST .../close` cancels any active run, then deletes the sandbox claim.

## Structured results

There is no separate one-shot path. A one-shot worker is an ordinary session with `idleTtlSeconds: 0`.

When a profile defines `outputSchema`, the agent hands in its result by calling a tool, `submit_result`, whose input schema is the `outputSchema`:

- The tool is a small MCP server built into the runner (`tars-brain-runner result-tool`). The orchestrator lists it in `session/new` as a **stdio** server, so the harness starts it as a child process and the Brain still listens on nothing.
- It validates the arguments against the schema. On a mismatch it returns the validation error to the agent, which can correct and call again.
- A valid result goes to the relay, which sends it to the orchestrator in a `result` frame. The orchestrator validates it once more and stores it as `Run.result`.
- A run that ends without a result fails with `RUN_ERROR` (`AGENT_ERROR`). An invalid result that reaches the orchestrator is dropped.

The same mechanism serves workers and Meta-Orchestrators, since it needs no Hands.
