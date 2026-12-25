---
name: go-tdd-race
description: >-
  Test-driven Go 1.26 development workflow with race detector, vet, staticcheck,
  and govulncheck verification inside hands-go-dev.
---

# Go TDD & Race Verification

Use this workflow when modifying Go code in `cmd/`, `internal/`, `pkg/`, or `test/conformance/`.

## Procedure

1. **Read before editing:** Inspect the target package, its interfaces, and existing `*_test.go` files using native `read_file`.
2. **Red:** Add or update focused unit/integration tests covering the expected behavior and failure/edge cases. Run `go test -race -run <TestName> ./<pkg>` and confirm it fails for the intended reason.
3. **Green:** Implement the smallest clean change that satisfies the contract and error handling rules. Follow existing repository style (standard library first, structured `slog` logging, explicit context propagation).
4. **Refactor & Verify:**
   ```sh
   go vet ./...
   go test -race ./<modified-packages>
   staticcheck ./<modified-packages>
   ```
   When touching `go.mod`, authentication, crypto, path handling, or HTTP parsing, also run:
   ```sh
   govulncheck ./...
   ```
5. If `internal/runtime/kube` or manifest contracts are affected, run `go test -race ./internal/runtime/kube`.
6. Check `git status` and `git diff` to ensure no unintended files or generated outputs drifted.

## Anti-Patterns

- Never edit `pkg/api/types_gen.go` or `pkg/agui/types_gen.go` by hand.
- Never drop `-race` when testing concurrency, channels, engine workers, relays, or hubs.
- Never ignore returned errors from `Close`, `Write`, or store transactions without justification.
