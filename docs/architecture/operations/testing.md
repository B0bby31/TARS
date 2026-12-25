# Testing

The contract is the definition of done, so "does TARS implement the spec" is answered by a machine.

**Today:** unit tests, the conformance suite, chaos tests, and a kind environment ([`e2e-plan.md`](../../e2e-plan.md)) that deploys the shipped manifests through Flux with the fake harness. Since cutover that environment and its smoke test have been rewritten for sessions and **not run**.

## Layers

| Layer | Runs against | Catches |
| --- | --- | --- |
| Unit | One package | Logic errors. |
| Translator golden files | Recorded ACP transcripts | Translation regressions. |
| **Conformance** | Any base URL | Deviations from the spec. |
| Stock client | Any base URL, `@ag-ui/client` | Breaking AG-UI compatibility. |
| Store integration | PostgreSQL | Ordering, transactions, migrations. |
| End-to-end | kind | Manifests, RBAC, sandboxes, the relay. |
| Chaos | kind | Lost or duplicated events under failure. |
| Network policy | A Cilium cluster | Boundaries that do not hold. |
| Real-harness smoke | A real cluster, manual | What a fake cannot reproduce. |

## Conformance suite

A black-box Go suite that takes a base URL and a token and knows nothing about TARS.

- Validates every response against [`openapi.yaml`](../../api/openapi.yaml) and every SSE frame against the [AG-UI schema](../../api/ag-ui/1.0/README.md).
- Covers what OpenAPI cannot express: ordering, terminal events, cursors, idempotent replay, interrupts, lifecycle clocks.
- Reads `GET /v1/capabilities` first. For a `false` flag it asserts `501 CAPABILITY_UNSUPPORTED`; turning a flag on activates that feature's tests.

## Fake harness

A scripted ACP program, strict about its input and able to misbehave on purpose. `internal/fakeharness`.

| It can | To test |
| --- | --- |
| Emit message, thought and tool-call updates; call real Hands | Translation and the Hands path. |
| Request permission; send updates afterwards | Interrupts and buffering between runs. |
| Sleep, hang, ignore cancel, crash mid-message | Timeouts, cancellation, message closing. |
| Burst output | Relay backpressure. |
| Call `submit_result`, validly and invalidly | Structured results. |
| Replay on `session/load` | Rehydration without duplicates. |

It also asserts what it receives: no file or terminal capabilities, the workspace as `cwd`, Hands on `localhost`, the fields ACP requires of every MCP server, and only the new message in a continuation prompt, as text or `resource_link` blocks.

## Chaos tests

Each runs a scripted session while injecting one failure, then asserts: sequence numbers strictly increasing, nothing repeated or missing, one terminal event per run.

- Kill the replica serving the client; kill the replica holding the relay mid-message.
- Kill the replica holding the relay before it stored anything of the turn; while the harness starts; after a client answered one question and abandoned another.
- Restart every replica in turn.
- Pause the database; drop the `LISTEN` connection.
- Kill the `brain` container; kill the sandbox pod (expect `RUN_ERROR`, then rehydration).

**Today** these are Go tests (`internal/app/chaos_test.go`): two replicas on one PostgreSQL share a fake Kubernetes API, and each sandbox is a relay process with the scripted harness, reaching the replicas through one address. A killed replica is one whose links are cut without a word and that stores nothing. The address can hold back traffic in either direction and cut every connection, which places a death between two steps. The pause makes every write fail. Killing a sandbox expects `RUN_ERROR` and a failed session: only waking from hibernation rehydrates. Relay replay, backpressure and close codes have unit tests of their own. Nothing here runs on kind yet.

## Security tests

| Test | Asserts |
| --- | --- |
| Hands guardrails (existing) | Workspace confinement, read-only mode, protected paths. |
| Container separation | `hands` cannot see the Brain's `$HOME`; `brain` cannot write the workspace or see the repository token; the Brain listens on nothing. |
| Symlink, per harness | A link in the workspace to the Brain's credentials is not readable through harness tools. |
| Pod identity | Attach is refused without the Brain's token. The repository token endpoint is refused for an unclaimed sandbox, with the Brain's token, and never returns another workspace's token. |
| `/mcp` (existing) | Depth, allowed profiles, child limit, cross-parent isolation. |
| Network (Cilium) | A sandbox cannot reach the public port, PostgreSQL or another sandbox; the orchestrator cannot reach a sandbox; an unlabelled pod reaches nothing. |

Until the Cilium tier exists, network policy changes are reviewed by hand.

## CI

| Trigger | Runs |
| --- | --- |
| Push | Unit, golden files, store integration, conformance in memory, stock client. |
| Pull request | Plus end-to-end and chaos on kind. |
| Nightly | Network policy tier. |
| Manual | Real-harness smoke. |

CI needs no secrets and no model access.
