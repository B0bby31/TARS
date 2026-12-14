---
name: security-review
description: >-
  Read-only security audit checklist for Kubernetes manifests, RBAC, container
  hardening, and code changes. Use when reviewing a repository, branch, or PR.
---

# Security Review

1. Inspect workloads for Pod Security Admission (`restricted`) compliance (`runAsNonRoot`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, `automountServiceAccountToken: false`).
2. Audit RBAC roles for least privilege and namespace scoping.
3. Check for hardcoded secrets, unsafe shell interpolation, and path traversal or symlink-escape risks.
4. Classify each verified finding by severity (`critical`, `high`, `medium`, `low`) with exact file paths and concise summaries.
