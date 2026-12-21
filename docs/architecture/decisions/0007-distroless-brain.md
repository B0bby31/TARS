# 0007: The Brain container is distroless and rootless

## Context

The Brain holds model credentials and processes attacker-controllable text. **Today** its image is `distroless/cc`, non-root, with no shell.

## Decision

Keep that. The `brain` container has no shell, package manager or interpreter beyond what the harness itself is; it runs non-root with a read-only root filesystem and no capabilities.

## Consequences

- A prompt-injected harness has nothing to execute with, even if its shell tool were enabled by mistake.
- Reading and searching files needs no shell, so [native reads](./0008-brain-reads-natively.md) fit.
- Each harness must run without a shell, Node.js or Python on the image, or ship as a single executable. True on paper for `agy` and Claude ([open question](../open-questions.md#1-harness-verification)).
- No git in the Brain.
