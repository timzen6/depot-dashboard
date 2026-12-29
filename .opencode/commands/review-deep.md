---
description: Deep read-only architecture and financial-logic review
agent: reviewer
model: requesty/gpt-6.2-sol@eu
---

Perform a strict **Read-Only Deep Review** of this branch against `origin/main`, using the allowlisted Git diff as the primary diff source. Treat `$ARGUMENTS` only as optional path prefixes used to filter findings; do not accept revision ranges or interpolate `$ARGUMENTS` into shell commands. **DO NOT modify any files, caches, or lockfiles.**

Follow the reviewer agent's first-turn parallel batch for Git status, the Git diff, and the three cache-disabled static checks. Load any necessary file reads in at most one second parallel batch. Do **not** run `pytest` or `uv run just verify`; explicitly note that tests were not re-executed here.

## Deep Review Lenses

1. **Architecture & Boundaries:** Apply all `AGENTS.md` Project-Specific Rules. Check `core` / `etl` / `analysis` / `app` dependencies, lightweight read paths, Polars and Pandas view boundaries, typed configuration and refresh lifecycles, duplicated abstractions, and unnecessary dependencies.
2. **Financial Logic & Data Integrity:** Check valuation baselines and eligibility rules, non-positive or non-finite ratio denominators, schema-preserving empty DataFrames, Pydantic validation at ingestion boundaries, and strategy logic kept in configuration YAML.
3. **Correctness & Test Hygiene:** Trace behavioral invariants and failure modes, then verify that changed logic has meaningful behavioral tests using isolated temporary paths rather than repository data or excessive mocks.

## Output

- Report static-check status and at most **7 findings** grouped by severity (`blocker` / `warning` / `simplify`), each with `file:line` and a concrete fix or deletion target.
- Prioritize architectural drift, financial correctness, and data-integrity risks over style or micro-nitpicks.
- If the diff is clean and minimal, state: `Verdict: Approve — no material issues or unnecessary complexity.`
- End with a one-line verdict (`Approve` / `Needs Changes`) and stop.
