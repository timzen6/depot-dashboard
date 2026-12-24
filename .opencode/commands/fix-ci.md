---
description: Inspect the latest failing ci.yml run (gh run list / gh run view --log-failed), fix the root cause, and verify with the repository quality gate
agent: build
---

Fix the latest failing run of the `ci.yml` workflow. Follow `AGENTS.md` throughout.

## Workflow

1. **Find the failing run:** `gh run list --workflow ci.yml --limit 10` and pick the newest run with a `failed`/`failure` conclusion.
2. **Inspect the logs:** `gh run view <run-id> --log-failed` to see the failing job's output.
3. **Fix the root cause** in code or config — do not weaken or skip the check.
4. **Verify locally:** Run the quality gate required by `AGENTS.md`. Fix any remaining failures.
5. **Commit & Push:** Follow `AGENTS.md`, then update the Pull Request for the current branch if one exists.
