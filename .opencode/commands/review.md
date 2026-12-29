---
description: Read-only diff review for correctness, complexity, and test quality
agent: reviewer
model: mistral/mistral-5-flash#high
---

Perform a strict **Read-Only Review** of this branch against `origin/main`, using the allowlisted Git diff as the primary diff source. Treat `$ARGUMENTS` only as optional path prefixes used to filter findings; do not accept revision ranges or interpolate `$ARGUMENTS` into shell commands. **DO NOT modify any files, caches, or lockfiles.**

In the first turn, run Git status, the Git diff, and these static checks in one parallel tool batch, following the reviewer agent's platform-specific MyPy variant:
- `git --no-optional-locks status --short`
- `git --no-optional-locks --no-pager diff --no-ext-diff --no-textconv origin/main...HEAD`
- `uv run --no-sync ruff check --no-cache --no-fix`
- `uv run --no-sync ruff format --check --no-cache`
- `uv run --no-sync mypy --config-file= --no-incremental --cache-dir=/dev/null --strict --ignore-missing-imports src`

Load any necessary file reads in at most one second parallel batch. MyPy intentionally ignores checkout configuration to avoid loading plugins; this supplemental strict check does not replace CI's project-configured MyPy gate. Do **not** run `pytest` or `uv run just verify`; explicitly note that tests were not re-executed here (covered by build/CI).

## Review Lenses

1. **Correctness & Contracts:** Find real bugs, broken invariants, swallowed errors, and missing behavioral tests for changed logic.
2. **Consolidation & Boundary Leaks:** Check duplicated logic, architecture or layer-boundary violations defined in `AGENTS.md` including its Project-Specific Rules, read paths instantiating write stacks, dead/single-use abstractions, unnecessary parallel paths, and spikes or unnecessary dependencies.
3. **Test Hygiene:** Check for tests without meaningful assertions, leaked filesystem or external state, over-mocking, and unnecessary shared test fixtures.

## Output

- Ignore formatting, naming, and micro-nitpicks under ~15 LOC unless they cause a bug or boundary leak.
- Report static-check status and at most **7 findings** grouped by severity (`blocker` / `warning` / `simplify`), each with `file:line` and a concrete fix or deletion target.
- If the diff is clean and minimal, state: `Verdict: Approve — no material issues or unnecessary complexity.`
- End with a one-line verdict (`Approve` / `Needs Changes`) and stop.
