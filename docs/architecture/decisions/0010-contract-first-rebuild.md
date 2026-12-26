# 0010: Rebuild against the contract

## Context

The existing code implements `/v1/tasks`: one prompt, one headless turn, one result. The v1 contract is built on sessions, runs, event streams and interrupts. The gap is in the core model, not the edges.

## Decision

Build the new API beside the old code, against the contract and its conformance suite, and remove the task API at cutover. No data is migrated.

## Consequences

- The contract, not the old behaviour, defines done.
- Components that do not depend on the API model are reused: Hands, the CRDs, skill packs, `seed-home`, the deployment and test environment ([what is reused](../implementation-plan.md#what-is-reused)).
- The old implementation stayed the working system until [cutover](../implementation-plan.md), when it was removed.
