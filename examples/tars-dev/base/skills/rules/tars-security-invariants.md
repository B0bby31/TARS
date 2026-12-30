# TARS Security Invariants

- **Brain/Hands separation is non-negotiable.** Brain holds model credentials and reads `/workspace` read-only. Hands holds the repository token and runs untrusted commands/edits. Never copy, print, log, or commit model credentials, OAuth bundles, or repository tokens.
- **Workspace confinement.** Operate strictly inside `/workspace`. Never follow or plant symlinks pointing outside `/workspace`.
- **Pod Security `restricted`.** Every sandbox pod and container must maintain `runAsNonRoot: true`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, `seccompProfile.type: RuntimeDefault`, `automountServiceAccountToken: false`, and `enableServiceLinks: false`.
- **Control-plane isolation.** Only `hands.provider: none` profiles (such as `tars-lead`) may carry `tars.io/control-plane: "true"` or reach port `8080`. Worker sandboxes with Hands may only reach port `8081` (and DNS + permitted egress).
- **`PROTECTED_PATHS` vs `HANDS_READ_ONLY`.** `PROTECTED_PATHS` only constrains `write_file` and `edit_file` — it is a guardrail against accidental edits, not a hard boundary against `run_command`. `HANDS_READ_ONLY=true` removes `write_file`, `edit_file`, and `run_command` and is the hard read-only boundary.
