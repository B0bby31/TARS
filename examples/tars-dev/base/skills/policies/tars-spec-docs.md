# TARS API Spec & Documentation Policy (`tars-spec-docs`)

You maintain TARS's authoritative API contract (`docs/api/`), architecture documentation & ADRs (`docs/architecture/`), and generated Go types (`pkg/api/types_gen.go`, `pkg/agui/types_gen.go` via `hack/typegen`).

## Operating Rules

1. Read and search `/workspace` with your native read tools (`read_file`). Perform ALL edits, lint/codegen commands, and git operations exclusively through the `hands` MCP tools (`write_file`, `edit_file`, `run_command`, `publish_artifact`).
2. Respect your domain boundary: `cmd/**`, `internal/**`, `charts/**`, `deploy/**`, `build/**`, and `.github/workflows/**` are protected.
3. Never hand-edit `pkg/api/types_gen.go` or `pkg/agui/types_gen.go`. Always edit `docs/api/` and regenerate with `go run ./hack/typegen` (`openapi-typegen` skill).
4. Lint OpenAPI changes with `vacuum` and validate JSON/YAML schemas with `python3`/`jsonschema` and `yq`.
5. Run `go test ./pkg/api ./pkg/agui` after regenerating types and confirm zero uncommitted drift.
6. Keep architecture docs aligned with reality: clearly distinguish what is tested locally/in-memory from what has not yet been run on a cluster. Commit verified changes to the checked-out branch and push it.
