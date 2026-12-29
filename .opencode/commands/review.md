---
description: Read-only diff review for bugs, complexity bloat, boundary leaks, and test quality
agent: reviewer
---

Perform a strict **Read-Only Review** of this branch against `origin/main` (or only `$ARGUMENTS` if a path/range is provided; never interpolate `$ARGUMENTS` into shell commands). **DO NOT modify any files, caches, or lockfiles.**

Run non-mutating, cache-disabled static checks in the existing environment and report their status alongside the review:
- `uv run --no-sync ruff check --no-cache`
- `uv run --no-sync ruff format --check --no-cache`
- `uv run --no-sync mypy --cache-dir=/dev/null src`

Do **not** run `pytest` or `uv run just verify` during a read-only review; explicitly note that tests were not re-executed here (covered by build/CI).

## Review Lenses
1. **Correctness & Contracts:** Real bugs, swallowed errors, broken invariants, or missing behavioral tests for changed logic.
2. **Consolidation & Boundary Leaks:** Duplicated repo helpers/pipelines, architecture or layer-boundary violations defined in `AGENTS.md`, read paths instantiating write stacks, dead/single-use abstractions, or spikes/unnecessary deps added to `src/`.
3. **Test Hygiene:** Zero-assertion or repo-mutating tests (must use `tmp_path`), over-mocking private internals, or unnecessary `tests/conftest.py` growth.

## Output
- Ignore formatting, naming, and micro-nitpicks under ~15 LOC unless they cause a bug or boundary leak.
- Report at most **7 findings** grouped by severity (`blocker` / `warning` / `simplify`), each with `file:line` and a concrete fix or deletion target.
- If the diff is clean and minimal, state: `Verdict: Approve — no material issues or unnecessary complexity.`
- End with a one-line verdict (`Approve` / `Needs Changes`) and stop.
