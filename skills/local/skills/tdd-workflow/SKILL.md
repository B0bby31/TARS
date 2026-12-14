---
name: tdd-workflow
description: >-
  Test-driven implementation workflow (red, green, refactor) inside a writable
  Hands sandbox. Use when implementing new features or bug fixes with tests.
---

# TDD Workflow

1. Inspect existing code and tests in `/workspace/repo` first.
2. Add or update focused unit/integration tests covering the desired behavior and edge cases, and observe them fail.
3. Implement the minimal clean change to make the suite pass.
4. Refactor any duplication while keeping tests green, then commit and open a PR.
