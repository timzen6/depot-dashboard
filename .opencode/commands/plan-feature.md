---
description: Plan a feature or bugfix and write a plan file to docs/work/plans/
agent: planner
---

Your job is to design a clear, concise implementation plan for: $ARGUMENTS

## Hard Rules
- **DO NOT write or modify application code.** Only create or update the plan Markdown file.
- **DO NOT create a feature branch, and NEVER commit anything to `main`** — no exceptions for plan files. Plans stay local until the feature branch exists (created later by `/implement-plan`), or are committed on that feature branch once it exists.
- Keep the plan lean and scannable — no boilerplate walls of text or append-only commit logs.

## Workflow

1. **Clarify Scope & Verify Reality:** Review the request and inspect only the relevant files in the repo (read-only tools). Before drafting, run three quick checks:
   - **Reuse & Subtraction Check:** Identify existing helpers, modules, or legacy shims to reuse, simplify, or delete before proposing new abstractions.
   - **Cross-Doc Invariant Check:** Verify alignment with `AGENTS.md`, `docs/adr/decisions.md`, and relevant project docs/skills. For Streamlit work, load the `streamlit-mvc` skill and follow its linked project strategy (do not plan backwards-compatibility shims or boundary violations).
   - **Empirical Data Check:** Do not invent arbitrary numerical cutoffs (staleness days, sample floors, unit scales). When a threshold or currency/unit rule matters, check actual distributions or edge cases in local data/tests first or flag the assumption explicitly.
   If critical requirements or trade-offs remain ambiguous, ask 2–3 targeted questions before writing the plan.

2. **Create or Compact Plan File:** Save the plan to `docs/work/plans/<kebab-case-slug>.md` using this exact 4-section structure:
   - **1. Goal & Scope:** 1–2 sentences on what will be built, plus explicit *Out of Scope* items. When using the single-PR escape hatch, state its one-sentence rationale here.
   - **2. Affected Files:** List of files to create, modify, or delete.
   - **3. Implementation Steps & Checkpoints:** Single-PR plans keep a plain numbered step list. Multi-PR plans rename this section to **3. PR Slices & Implementation Steps** and use this checkbox format:
     ```markdown
     - [ ] **PR 1: <concise title>**
       - Affected: `<file1>`, `<file2>`
       - Steps: 1. ... 2. ...
       - Verify: `uv run just verify`
     ```
     **Rolling Compaction Rule:** When updating a multi-PR plan after merges, collapse completed `[x]` slices to a 2–3 line summary with PR/commit reference and schedule durable invariants for `docs/adr/decisions.md` or `docs/knowledge/` — do not append multi-paragraph implementation logs or separate handoff sections.
     Mark a **Checkpoint** only for a high-risk decision (hard to reverse or major domain trade-off) — never for routine pauses; `/implement-plan` runs straight through to the PR.
   - **4. Verification:** State `uv run just verify` as the quality gate, plus focused manual UI/CLI checks (empty schemas, non-positive/non-finite denominators, strict FX gaps, selection stability).
   - **PR Sizing & Escape Hatch:** Default to **1 PR** for small/medium tasks. Keep each slice at **<= 400 net LOC** (`src` + `tests`) whenever possible; split larger work (6–8+ heavily changed files or mixed cleanup + feature work) into sequential, independently green vertical PR slices inside **the single plan file**, following `.opencode/agents/planner.md` — no nested child plan files, zero dead intermediate code, and zero temporary compatibility shims. Omit slicing if splitting would force temporary compatibility shims/dead helpers or if the user explicitly requests a single PR; state a one-sentence rationale under **1. Goal & Scope**.

3. **Optional Issue Check:** Ask the user if they want to create a concise GitHub Issue now or defer it until implementation starts (`/implement-plan` checks again).
4. **Hard Stop:** Output the path to the created plan file and stop. Wait for the user to review it and add inline comments directly in the file.
