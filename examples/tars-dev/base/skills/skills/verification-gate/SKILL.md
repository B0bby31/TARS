---
name: verification-gate
description: >-
  Run the right static, lint, manifest, and test checks for every changed file
  before committing or reporting completion.
---

# Verification Gate

Always run the checks matching your modified paths after your final edit:

| Modified paths | Required checks |
| --- | --- |
| `cmd/`, `internal/`, `pkg/`, `test/conformance/` | `go vet ./...`, `go test -race ./<pkgs>`, `staticcheck ./<pkgs>` |
| `internal/store/postgres/`, HA tests | `TEST_DATABASE_URL="$(tars-pg-ephemeral start)"` + `go test -race -count=1 ./internal/store/postgres/...` |
| `docs/api/` | `vacuum lint docs/api/openapi.yaml`, `go run ./hack/typegen`, `go test ./pkg/api ./pkg/agui` |
| `charts/tars/` | `helm lint charts/tars`, `helm template ... \| kubeconform -strict -ignore-missing-schemas -summary` |
| `deploy/`, `examples/*/manifests/`, `examples/*/overlays/` | `kustomize build <dir> \| kubeconform -strict -ignore-missing-schemas -summary`, `yamllint -d relaxed <files>` |
| `*.Dockerfile` | `hadolint <Dockerfile>` |
| `*.sh` | `bash -n <script>` and `shellcheck <script>` |
| Client / AG-UI flows | `hack/stock-client.sh` |

## Reporting Rules

- Never report a check as passing unless it exited `0` after the final edit.
- List any check skipped because a required tool or live cluster is unavailable, and state why.
