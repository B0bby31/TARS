# 0017: `agy` gets its configuration from a seeded home

> **Status:** Init-container and per-pool parts superseded by [ADR 0019](./0019-harness-agnostic-profiles-and-runner.md) once the harness-decoupling rebuild lands. The `agy >= 1.5.30` gate, pinned binary verification, bundle sanitization, and `--settings` lockdown remain in force inside `tars-brain-runner`.

## Context

Claude takes its tool restrictions and policy in `_meta` of `session/new` ([ADR 0012](./0012-harness-options-in-session-meta.md)). `agy acp` reads them from `settings.json` and `GEMINI.md` in its home, and logs in from files there. The Brain's home is an `emptyDir` and its image has no shell. `agy` before 1.5.30 ignored deny rules under ACP.

## Decision

- **An init container of the Brain image runs `tars-brain-runner seed-home`.** It alone mounts the OAuth bundle. It writes the login, the settings, the policy and the skills into the home the `brain` container then starts with.
- **What a profile configures comes from a ConfigMap** mounted at `/profile-cfg`: `capabilities.json`, `POLICY.md`, `skills.json`, each optional. `pkg/contract` is those three and nothing else. Capabilities only tighten the image's settings.
- **MCP servers, policy, rules and skills in the OAuth bundle are discarded.** Servers come in `session/new` only. The bundle is extracted beneath the home, as `0600` files in `0700` directories whatever it says, and one with a link that leads outside is refused.
- **The harness is started as `agy --settings <seeded file> acp`.** Without a seeded home that file is missing and `agy` exits.
- **`seed-home` refuses an `agy` older than 1.5.30**, a pre-release of 1.5.30 included, so such an image never gets a login.
- **The image pins `agy`**, now 1.6.4, by archive URL and SHA-512 per architecture. The vendor's manifest is not read at build time.
- **The image's settings** allow reading and the session's MCP servers (`hands`, `tars`, `tars-result`) without asking, deny commands and writes, and keep the harness inside the workspace. Anything else asks, which becomes an interrupt.

## Consequences

- The login is in the `brain` container's home, as Claude's credential is in its environment. Hands mounts neither.
- A profile's settings are fixed per pool, which is what warm pools need.
- `sessionMeta` is not used for `agy`; what its `_meta` accepts is not documented.
