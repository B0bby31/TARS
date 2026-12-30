---
name: openapi-typegen
description: >-
  Update docs/api specifications, lint OpenAPI schemas with vacuum, regenerate
  pkg/api and pkg/agui via hack/typegen, and verify zero drift.
---

# OpenAPI Contract & Typegen Workflow

Use this workflow when editing `docs/api/` (`openapi.yaml`, `api-spec.md`, `live-views.md`, `ag-ui/1.0/`) or `docs/architecture/`.

## Procedure

1. Edit the authoritative spec first (`docs/api/openapi.yaml` and/or `docs/api/api-spec.md`).
2. Keep ADR 0006 compatibility rules intact (additive changes, `camelCase` fields, `snake_case` enums, `SCREAMING_SNAKE_CASE` error codes, `501 CAPABILITY_UNSUPPORTED` for disabled flags).
3. Lint OpenAPI and check YAML validity:
   ```sh
   vacuum lint docs/api/openapi.yaml
   yq eval '.' docs/api/openapi.yaml >/dev/null
   ```
4. Regenerate Go types (never hand-edit generated files):
   ```sh
   go run ./hack/typegen
   ```
5. Verify generated packages compile and pass tests:
   ```sh
   go test ./pkg/api ./pkg/agui
   ```
6. Inspect `git diff pkg/api pkg/agui docs/api` to verify changes are minimal, intentional, and synchronized across prose spec and OpenAPI schema.
