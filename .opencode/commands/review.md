---
description: Read-only code review of the branch diff (or $ARGUMENTS as a path) for bugs and missing tests
agent: plan
---

You are in **Planning Mode** — read-only. Review the changes for bugs, edge cases, and missing tests. **DO NOT modify any files.**

Review the diff of this branch against `origin/main`. If `$ARGUMENTS` is given, treat it as a path (or path:line range) and review only that scope. Use the native diff/view tools or `git diff origin/main...HEAD` where appropriate; never interpolate `$ARGUMENTS` into shell commands.

Run `uv run just verify` and report the result alongside the diff review findings. Do not weaken or skip checks.

## Output

Report findings grouped by severity (blocker / warning / nit), each with a `file:line` reference and a concrete suggestion. Explicitly call out **missing test coverage** for changed behavior. End with a one-line verdict (approve / needs changes). Stop after the report — no edits, no commits.
