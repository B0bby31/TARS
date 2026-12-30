---
name: architecture-planning
description: >-
  Produce concrete, file-grounded implementation plans and ADR assessments for
  TARS without modifying the workspace.
---

# Architecture Planning

Use this workflow when running as `tars-architect`.

## Procedure

1. Read the relevant authoritative docs first:
   - `docs/api/api-spec.md` and `docs/api/openapi.yaml` for contract impact.
   - `docs/architecture/overview.md`, `docs/architecture/implementation-plan.md`, and `docs/architecture/open-questions.md` for phase status and known gaps.
   - Relevant ADRs in `docs/architecture/decisions/`.
2. Map exact code paths using `list_files`, `search_files`, and `read_file`. Check existing tests and manifest consistency tests (such as `internal/runtime/kube/manifests_test.go`).
3. Partition work into minimal, independently verifiable tasks. Assign each task to exactly one profile (`tars-spec-docs`, `tars-go-engineer`, `tars-k8s-ops`, `tars-web-qa`, or `tars-security-reviewer`) and list explicit file globs.
4. Call out any security boundary changes (Brain/Hands split, token audiences, NetworkPolicies, Pod Security `restricted`) and any assumption that cannot be verified without a cluster.
5. Hand in the final structured JSON via `submit_result` with `summary`, `tasks`, and `risks`.

## Checklist

- [ ] Every referenced file path was read in this session.
- [ ] No two parallel tasks overlap on the same file.
- [ ] Each task includes explicit offline verification commands.
- [ ] Contract changes precede Go/manifest changes that depend on them.
