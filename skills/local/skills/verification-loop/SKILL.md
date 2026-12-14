---
name: verification-loop
description: >-
  Run build, lint, static validation, and test checks before committing or
  opening a pull request. Use whenever making code or Kubernetes manifest
  changes.
---

# Verification Loop

1. Identify the checks applicable to the modified files (unit tests, linters, `kubectl --dry-run=client`, `kustomize build`, `helm lint`).
2. Run every check inside the `sandbox` using `run_command` after your final edit.
3. Never report checks as passing unless all commands exited 0 after the final edit.
