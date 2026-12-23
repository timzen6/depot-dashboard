---
description: Read-only diff review for bugs, complexity bloat, boundary leaks, and test quality
agent: plan
---

Perform a strict **Read-Only Review** of this branch against `origin/main` (or only `$ARGUMENTS` if a path/range is provided; never interpolate `$ARGUMENTS` into shell commands). **DO NOT modify any files.**

Run `uv run just verify` and report its status alongside the review.

## Review Lenses
1. **Correctness & Contracts:** Real bugs, swallowed errors, broken invariants, or missing behavioral tests for changed logic.
2. **Consolidation & Boundary Leaks:** Duplicated repo helpers/pipelines, `src/core|etl|analysis` runtime-importing `src/app`, read paths instantiating write stacks, dead/single-use abstractions, or spikes/unnecessary deps added to `src/`.
3. **Test Hygiene:** Zero-assertion or repo-mutating tests (must use `tmp_path`), over-mocking private internals, or unnecessary `tests/conftest.py` growth.

## Output
- Ignore formatting, naming, and micro-nitpicks under ~15 LOC unless they cause a bug or boundary leak.
- Report at most **7 findings** grouped by severity (`blocker` / `warning` / `simplify`), each with `file:line` and a concrete fix or deletion target.
- If the diff is clean and minimal, state: `Verdict: Approve — no material issues or unnecessary complexity.`
- End with a one-line verdict (`Approve` / `Needs Changes`) and stop.
