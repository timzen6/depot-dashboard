---
description: Read-only code review of the branch diff (or $ARGUMENTS as a path) for bugs and missing tests
agent: plan
---

You are in **Planning Mode** — read-only. Review the changes for bugs, edge cases, and missing tests. **DO NOT modify any files.**

Review the diff of this branch against `origin/main`:

!`git diff origin/main...HEAD`

If `$ARGUMENTS` is given, treat it as a path (or path:line range) and review that instead:

!`git diff origin/main...HEAD -- $ARGUMENTS`

## Output

Report findings grouped by severity (blocker / warning / nit), each with a `file:line` reference and a concrete suggestion. Explicitly call out **missing test coverage** for changed behavior. End with a one-line verdict (approve / needs changes). Stop after the report — no edits, no commits.
