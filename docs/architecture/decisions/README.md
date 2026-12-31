# Decisions

Why the design is shaped the way it is. Each record is short: context, decision, consequences. A decision is changed by editing its record and the documents that cite it.

| # | Decision |
| --- | --- |
| [0001](./0001-ag-ui-client-protocol.md) | AG-UI is the client protocol. |
| [0002](./0002-acp-harness-protocol.md) | ACP is the harness protocol, and it stays internal. |
| [0003](./0003-session-sandbox.md) | One sandbox per session; Brain and Hands are separate containers in it. |
| [0004](./0004-outbound-relay.md) | The Brain dials out, and its relay does no translation. |
| [0005](./0005-postgres-event-log.md) | PostgreSQL is the event log and the coordination layer. |
| [0006](./0006-api-versioning.md) | The API version is independent of binary versions. |
| [0007](./0007-distroless-brain.md) | The Brain container is distroless and rootless. |
| [0008](./0008-brain-reads-natively.md) | The Brain reads the workspace natively; edits and execution go through Hands. |
| [0009](./0009-no-hibernation-while-awaiting-interrupt.md) | A session awaiting an interrupt is not hibernated. |
| [0010](./0010-contract-first-rebuild.md) | Rebuild against the contract instead of evolving the task API. |
| [0011](./0011-claude-first-harness.md) | Claude is the first harness. |
| [0012](./0012-harness-options-in-session-meta.md) | Harness options travel in `session/new`. |
| [0013](./0013-hands-prepare-endpoint.md) | The workspace is prepared over plain HTTP. |
| [0014](./0014-control-plane-token.md) | The control-plane token names its session. |
| [0015](./0015-live-views.md) | Live views are declared by the profile, and the terminal is a record. |
| [0016](./0016-hibernation.md) | Hibernation is a profile's property, and suspension is ordered by the admission lock. |
| [0017](./0017-agy-session-harness.md) | `agy` gets its configuration from a seeded home. |
| [0018](./0018-sandbox-network-policy-management.md) | Every sandbox template says who manages its network policy. |
| [0019](./0019-harness-agnostic-profiles-and-runner.md) | Harness-agnostic profiles and runtime harness selection. |
| [0020](./0020-harness-broker-auth-and-models.md) | Dedicated harness broker for authentication and dynamic model discovery. |
