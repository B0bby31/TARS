---
name: k8s-manifest-hardening
description: >-
  Design and validate TARS Kubernetes manifests, Helm charts, Kustomize overlays,
  RBAC, and NetworkPolicies for Pod Security restricted and zero-trust isolation.
---

# Kubernetes Manifest Hardening

Use this workflow when editing `deploy/`, `charts/`, `examples/*/manifests/`, or `examples/*/overlays/`.

## Required Security Controls

- **Pod Security `restricted`:**
  - Pod: `runAsNonRoot: true`, `seccompProfile.type: RuntimeDefault`, `automountServiceAccountToken: false`, `enableServiceLinks: false`.
  - Container: `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`.
- **Brain / Hands separation:**
  - `oauth-seed` mounted ONLY on `seed-home` init container (UID 65532).
  - `attach-token` (`audience: tars-attach`) mounted ONLY on `brain`.
  - `workspace-token` (`audience: tars-workspace-token`) mounted ONLY on `hands`.
  - `workspace` mounted `readOnly: true` on `brain` and read-write on `hands` with shared `fsGroup: 2000`.
  - `brain` never has `envFrom` secrets for `agy` profiles; `hands` never mounts `brain-home` or `brain-state`.
- **Control-plane isolation:** Only `hands.provider: none` sandboxes may carry `tars.io/control-plane: "true"` or egress to port `8080`.
- **Least-privilege RBAC:** Namespace-scoped `Role`s over `ClusterRole`s, explicit `resourceNames` where possible (e.g., `Lease`, workspace token `Secret`s).

## Offline Validation

```sh
helm lint charts/tars
helm template tars charts/tars --set auth.apiToken=test --set auth.databaseUrl=postgres://u:p@h/db | kubeconform -strict -ignore-missing-schemas -summary
kustomize build <dir> | kubeconform -strict -ignore-missing-schemas -summary
yamllint -d relaxed <modified-yaml-files>
```

Keep `charts/tars/crds/` byte-identical to `deploy/crds/` when updating CRDs.
