---
description: Ship a small, well-scoped task end-to-end in one run (docs update, minor fix, small refactor) — issue, branch, implement, verify, PR
agent: build
model: mistral/mistral-5-flash#low
---

You are in **Ship Mode** for: $ARGUMENTS — a small, well-scoped task, given either as a GitHub Issue number (`#<nr>`) or a short description. Execute end-to-end in one run; no plan file needed.

## Workflow

1. **GitHub Issue:** If `$ARGUMENTS` is an issue number (`#<nr>`), use that issue. Otherwise create a concise one via `gh issue create`.
2. **Branch:** Follow the branch and upstream rules in `AGENTS.md`.
3. **Implement:** Make the change directly — keep it small and focused.
4. **Verify:** Run the quality gate required by `AGENTS.md` and fix any failures.
5. **Commit & Pull Request:** Follow `AGENTS.md`. Open a Pull Request with `Closes #<nr>` and a brief summary of the change in the PR body.
