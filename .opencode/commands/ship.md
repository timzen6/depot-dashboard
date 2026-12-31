---
description: Ship a small, well-scoped task end-to-end in one run (docs update, minor fix, small refactor) — issue, branch from origin/main, implement, check/test, PR
agent: build
model: mistral/mistral-5-flash#high
---

You are in **Ship Mode** for: $ARGUMENTS — a small, well-scoped task, given either as a GitHub Issue number (`#<nr>`) or a short description. Execute end-to-end in one run; no plan file needed.

## Workflow

1. **GitHub Issue:** If `$ARGUMENTS` is an issue number (`#<nr>`), use that issue. Otherwise create a concise one via `gh issue create` (follow the fail-fast rule in `AGENTS.md` if `gh` auth fails).
2. **Branch:** Run `just new-branch <type>/<nr>-<slug>` (`feat` / `fix` / `chore` as appropriate) to fetch `origin/main`, create a fresh branch, and push it upstream. **Never commit to `main`.**
3. **Implement:** Make the change directly — keep it small and focused. Isolate `.gitignore` and local workspace/config exclusions in a clean commit before feature work; use small, logical checkpoints after each green stage (`uv run just verify` + real-data smoke check when applicable), not giant multi-stage diffs.
4. **Verify:** Run `uv run just verify` and fix any failures. Before finalizing the PR, run a subtraction/readability pass on every touched module `> 250` LOC.
5. **Commit & Pull Request:** Commit with **Conventional Commits** and explicit `git add <file>` (never `git add .`, never touch `docs/work/ideas/`), push, and open a Pull Request with `Closes #<nr>` and a brief summary of the change in the PR body.
