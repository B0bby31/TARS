---
name: delegation-waves
description: >-
  Decompose TARS engineering tasks into non-overlapping parallel waves across
  specialized agy child profiles using the tars control-plane MCP server.
---

# Delegation Waves

Use this workflow whenever coordinating multi-file or cross-layer work as `tars-lead`.

## Wave Structure

1. **Discover:** Call `list_profiles` and verify every target profile reports `runnable: true`.
2. **Wave 1 — Architecture (optional for trivial fixes):** Spawn `tars-architect` on the target branch with the problem statement. Call `wait_for_runs` and inspect `run.result`.
3. **Wave 2 — Parallel Implementation:** Assign each task to the narrowest matching worker profile:
   - `tars-spec-docs`: `docs/api/`, `docs/architecture/`, `hack/typegen` outputs (`pkg/api`, `pkg/agui`).
   - `tars-go-engineer`: `cmd/`, `internal/`, `pkg/`, `test/conformance/`.
   - `tars-k8s-ops`: `deploy/`, `charts/`, `build/`, `hack/e2e/`, `test/e2e/`.
   Ensure no two concurrent children edit the same files. Give each child its exact scope, target ref/branch, and required verification commands.
4. **Wave 3 — QA & Security Gate:** After implementation waves finish:
   - Spawn `tars-web-qa` if client-facing API/SSE/AG-UI or live-view paths changed.
   - Spawn `tars-security-reviewer` on the resulting branch before completing the task.
5. **Cleanup:** Call `close_session` on completed child sessions promptly to release warm-pool sandboxes.

## Anti-Patterns

- Never spawn a worker for a task outside its `PROTECTED_PATHS` boundary (for example, asking `tars-go-engineer` to edit `charts/`).
- Never launch Wave 2 contract-dependent Go edits before Wave 2 `tars-spec-docs` finishes updating `docs/api/` and regenerating types.
- Never silently ignore a `pendingInterrupts` entry returned by `wait_for_runs`; inspect and surface or resolve it explicitly.
