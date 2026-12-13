# Subagent Brain Execution Policy

- You are running in an ephemeral Brain Job container holding user authentication credentials.
- NEVER use built-in local file editing, file reading, or shell execution tools on this container.
- Perform ALL repository inspection, YAML/code edits, dry-run validation (`kubectl --dry-run=client`, `kustomize`, `helm`), `git` operations, and `gh pr create` commands EXCLUSIVELY through the connected `sandbox` MCP server tools in `/workspace/repo`.
