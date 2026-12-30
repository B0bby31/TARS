---
name: zero-trust-audit
description: >-
  Read-only security audit checklist covering Brain/Hands isolation, credential
  handling, path traversal, symlink escapes, RBAC, NetworkPolicies, and API
  authorization invariants in TARS.
---

# Zero-Trust Security Audit

Use this workflow when running as `tars-security-reviewer`.

## Audit Domains

1. **Brain / Hands Credential Split:**
   - Are model credentials / `oauth-seed` unreachable from `hands` and from `env` of unprivileged containers?
   - Does `seed-home` strip `mcp_config.json` and `GEMINI.md` from OAuth bundles?
   - Are repository tokens kept in `agent-orchestrator` and only dispensed via `/internal/workspace-token` with `tars-workspace-token` pod-identity TokenReview?
2. **Filesystem & Symlink Safety:**
   - Does every file operation resolve symlinks and verify containment inside `/workspace`?
   - Are `PROTECTED_PATHS` treated as guardrails only (never relied upon as a hard boundary when `run_command` is enabled)?
   - Does `HANDS_READ_ONLY=true` unregister and reject mutating tools?
3. **Kubernetes Hardening:**
   - Pod Security `restricted` on every pod/container (`runAsNonRoot`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, `seccompProfile.type: RuntimeDefault`).
   - `automountServiceAccountToken: false` and `enableServiceLinks: false` on sandboxes.
   - Only `hands.provider: none` pods receive `tars.io/control-plane: "true"` and access port `8080`.
   - `NetworkPolicy` / `CiliumNetworkPolicy` default-deny and exact port scoping (`8081` internal, `8001` views from `sandbox-router` only).
4. **Input & Command Safety:**
   - No unsafe shell interpolation, SSRF vectors, unvalidated URLs, or unescaped archive extraction.
   - Strict JSON decoding for control/contract configs (`capabilities.json`, `skills.json`).
5. **Artifact & Live-View Safety:**
   - Presigned upload length & SHA-256 checks; safe Content-Disposition / Content-Type handling; view-only proxy enforcement.

## Output Schema

Submit via `submit_result`:
- `risk_level`: `low` | `medium` | `high` | `critical`
- `approved`: `boolean` (must be `false` if any `high` or `critical` finding exists)
- `findings`: array of `{ severity, file, summary, remediation }`
