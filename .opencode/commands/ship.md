---
description: Ship a small, well-scoped task end-to-end in one run (docs update, minor fix, small refactor) — issue, branch from origin/main, implement, check/test, PR
agent: build
---

You are in **Ship Mode** for: $ARGUMENTS — a small, well-scoped task, given either as a GitHub Issue number (`#<nr>`) or a short description. Execute end-to-end in one run; no plan file needed.

## Workflow

1. **GitHub Issue:** If `$ARGUMENTS` is an issue number (`#<nr>`), use that issue. Otherwise create a concise one via `gh issue create` (follow the fail-fast rule in `AGENTS.md` if `gh` auth fails).
2. **Branch:** Run `git fetch origin main`, then create a fresh branch from `origin/main`: `git checkout -b <type>/<nr>-<slug> origin/main` (`feat` / `fix` / `chore` as appropriate). **Never commit to `main`.** Push the new branch upstream.
3. **Implement:** Make the change directly — keep it small and focused.
4. **Verify:** Run `uv run just check && uv run just test` and fix any failures.
5. **Commit & Pull Request:** Commit with **Conventional Commits** and explicit `git add <file>` (never `git add .`, never touch `docs/work/ideas/`), push, and open a Pull Request with `Closes #<nr>` and a brief summary of the change in the PR body.
