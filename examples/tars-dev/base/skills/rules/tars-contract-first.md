# TARS Contract-First Rule

- `docs/api/` (`api-spec.md`, `openapi.yaml`, `live-views.md`, and `ag-ui/1.0/`) is the authoritative API contract. Implementation and architecture docs must match it, never silently redefine it.
- Never hand-edit generated files: `pkg/api/types_gen.go` and `pkg/agui/types_gen.go`.
- When changing `docs/api/openapi.yaml` or `docs/api/ag-ui/1.0/`, regenerate with `go run ./hack/typegen` and verify `git diff` is clean after regeneration.
- Additive changes follow ADR 0006 (`docs/architecture/decisions/0006-api-versioning.md`). Unimplemented optional features must advertise `false` in `GET /v1/capabilities` and return `501 CAPABILITY_UNSUPPORTED`.
- Wire casing rules: JSON fields and query/path params are `camelCase`; enum strings are lowercase `snake_case`; fleet SSE event names are `<resource>.<action>`; error codes and AG-UI event types are `SCREAMING_SNAKE_CASE`.
