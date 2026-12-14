---
name: planning
description: >-
  Decompose complex multi-step engineering goals into safe, parallelizable child
  tasks and verification gates. Use when acting as the Meta-Orchestrator.
---

# Orchestration Planning

1. Call `list_profiles` to inspect runnable worker and reviewer profiles and their capabilities.
2. Break the goal into independent child tasks on writable worker profiles, then schedule read-only `security-reviewer` checks against resulting branches/PRs.
3. Wait for waves using `wait_for_tasks` and inspect logs or `result_json` before synthesizing the final report.
