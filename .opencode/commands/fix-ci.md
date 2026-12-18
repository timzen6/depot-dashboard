---
description: Inspect the latest failing ci.yml run (gh run list / gh run view --log-failed), fix the root cause, and verify with uv run just check && uv run just test
agent: build
---

Fix the latest failing run of the `ci.yml` workflow. Follow the fail-fast rule in `AGENTS.md` if `gh` auth fails (retry at most once, then stop and ask).

## Workflow

1. **Find the failing run:** `gh run list --workflow ci.yml --limit 10` and pick the newest run with a `failed`/`failure` conclusion.
2. **Inspect the logs:** `gh run view <run-id> --log-failed` to see the failing job's output.
3. **Fix the root cause** in code or config — do not weaken or skip the check.
4. **Verify locally:** `uv run just check && uv run just test`. Fix any remaining failures.
5. Commit with **Conventional Commits** and explicit `git add <file>` (never `git add .`, never touch `docs/work/ideas/`), push, and update the Pull Request for the current branch if one exists.
