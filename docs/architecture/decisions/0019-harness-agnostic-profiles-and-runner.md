# 0019: Harness-agnostic profiles and runtime harness selection

## Context

`AgentProfile` currently requires `spec.brain.harness` and `spec.brain.image`, plus harness-specific `spec.brain.sessionMeta` for Claude ([ADR 0012](./0012-harness-options-in-session-meta.md)) or per-pool ConfigMaps and a `seed-home` init container for `agy` ([ADR 0017](./0017-agy-session-harness.md)). That couples agent roles and skills to a single harness, forces separate Brain images (`session-brain` and `agy-brain`), multiplies warm pools by `profiles × harnesses`, and stores model credential Secrets in `agent-sandboxes`.

## Decision

- **`AgentProfile` is decoupled from the Brain.** `spec.brain` is replaced by harness-agnostic fields: `policy`, `policyFrom`, `skills` (refs to `SkillPack`s), `capabilities` (`workspaceRead`, `webTools`, `slashCommands`), `hands`, `sandbox` (`warmPool`, `hibernate`, `liveViews`), `outputSchema`, `orchestration`, `limits`, and optional `defaults` / `allowedHarnesses`.
- **`AgentProfile` stays linked to a `SandboxWarmPool`, shared across profiles and harnesses.** The pool fixes the Hands shape (`tars-hands`, `hands-desktop`, or none), read-only mode, live views, persistence PVCs, and network policy labels. Policy, skills, harness selection, and credentials are delivered at claim time so many profiles and all harnesses share one pool.
- **One unified distroless Brain image (`session-brain`).** Built from `gcr.io/distroless/cc-debian13:nonroot` (non-root, read-only rootfs, no shell), it ships `tars-brain-runner` and every supported harness binary (`claude-agent-acp` + `claude`, and `agy` + `/app/settings.json`). `agy-brain.Dockerfile` and the `seed-home` init container are retired.
- **On-claim bootstrap via the internal port (`:8081`).** Warm pods start straight into `tars-brain-runner relay` with an empty `/home/brain` `emptyDir` and wait. When `relay.Start` names the session's `harness`, `model`, and workspace, the runner fetches one-time payloads authenticated with its pod-bound `tars-attach` token (issued once per pod UID, mirroring `/internal/workspace-token`):
  - `/internal/harness-credential` — returns *only* the chosen harness's credential (Claude API key/OAuth token/credentials, or `agy` OAuth bundle).
  - `/internal/session-bundle` — returns the session's resolved policy, harness-agnostic capabilities, and ConfigMap `SkillPack` files.
- **`tars-brain-runner` stages the selected harness at runtime.**
  - For `agy`: extracts the OAuth bundle, writes `GEMINI.md`, skills/rules, rendered `settings.json`, marks `mcp/` `0500`, enforces `agy >= 1.5.30`, and execs `agy --settings ... acp --disable-telemetry`.
  - For `claude`: stages credentials (file or environment), stages skills if configured, builds a clean environment holding only Claude's credential, and execs `claude-agent-acp`.
  - For persistent (hibernating) pools: a single neutral PVC is mounted at `/var/lib/tars/state`, and the runner symlinks the chosen harness's session directory (`.claude/projects` or `.gemini/antigravity-cli/conversations`) into it before starting the harness.
- **Per-harness ACP translation stays in the orchestrator.** `internal/acplink` / `internal/harness` maps the session's harness-agnostic policy, capabilities, and selected `model` into ACP `session/new` `_meta`, `session/set_model`, or `session/set_config_option`. The relay keeps forwarding raw ACP untouched ([ADR 0004](./0004-outbound-relay.md)).

## Consequences

- **Intentional breaking change:** removing `AgentProfile.spec.brain`, `agy-brain.Dockerfile`, the `seed-home` init container, and `sandboxes.brainCredentials` / `sandboxes.agy` ships cleanly without a legacy `spec.brain` shim or dual-schema support.
- Supersedes [ADR 0012](./0012-harness-options-in-session-meta.md) (`sessionMeta` on `AgentProfile`) and the init-container and per-pool parts of [ADR 0017](./0017-agy-session-harness.md).
- Zero model credential Secrets live in `agent-sandboxes`. Warm pods hold no credentials until claimed and pick up newly logged-in or rotated credentials immediately without rolling pools.
- The single Brain image is larger because it carries all supported harness binaries; it remains distroless and shell-free.
- ConfigMap `SkillPack`s work across shared warm pools. OCI `ImageVolume` `SkillPack`s remain an optional per-template mount when a profile needs immutable large packs.
