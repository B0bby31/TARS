# 0003: One sandbox per session, Brain and Hands as separate containers

## Context

The agent's reasoning needs model credentials. The code it runs is untrusted. The Brain also needs to read the repository directly ([ADR 0008](./0008-brain-reads-natively.md)), which means sharing a volume with Hands. Sandboxes run under Kata, so a pod is a VM.

Two shapes were considered: Brain and Hands as two sandboxes sharing a volume across pods, or as two containers in one sandbox.

## Decision

Each session runs in **one `agent-sandbox` `Sandbox`**: one pod, one Kata VM, with a `brain` container holding the model credential and a `hands` container holding the repository token and running all code. Described in [session sandbox](../components/session-sandbox.md).

## Why one sandbox

- **Simplicity.** One object to claim, suspend and delete. The workspace is an ordinary pod volume: no cross-pod claim, no node pinning, no storage access-mode constraints.
- **MCP on `localhost`.** `sandbox-router` leaves the tool path.
- **The cost is bounded.** What the two-sandbox shape adds is a VM boundary between Brain and Hands. Without it, the worst case is the loss of the agent's own credentials.

## Accepted risk

A guest-kernel exploit from `hands` reaches the `brain` container without leaving the VM, and yields the model credential and the attach credential. Accepted on three conditions:

1. The model credential is low-value: scoped, spend-limited, rotatable.
2. The Kata guest kernel is kept patched.
3. The attach credential is short-lived and bound to the pod, since network policy can no longer tell Brain from Hands.

## Consequences

- Brain and Hands share a network identity and `localhost`; the Brain must listen on nothing.
- Images are paired per profile; one template and warm pool per profile.
- A warm sandbox exists before its session, so nothing session-specific can be mounted, the repository and its token included. Each container authenticates as its pod instead, and the workspace is cloned after the claim.
- Moving the credential out of the pod later (a proxy) would remove the accepted risk without changing this shape.
