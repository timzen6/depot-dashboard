---
description: Run a strict, evidence-based Complexity, Consolidation & Harness Audit and write the report to docs/work/audits/
agent: planner
---

Conduct a strict **Complexity, Consolidation & Harness Audit** of this repository and write the final report to `docs/work/audits/<YYYY-MM-DD>-codebase-audit.md` (using today's UTC date).

Your objective is to surface **structural consolidation opportunities, test-suite bloat, architectural inversions, and missing mechanical guardrails** — not new features, style nitpicks, or minor local renames.

> **Model note:** For deep full-repo audits, consider switching to a frontier reasoning model better suited to macro-consolidation analysis.

### Project Context & Arguments
- **Inherit repository policy from `AGENTS.md`:** Read `AGENTS.md` first (including `## Project-Specific Rules` for backwards-compatibility posture, layer boundaries, and single-source-of-truth rules). Where no backwards compatibility is required, prefer clean deletion over deprecation shims.
- **Respect `$ARGUMENTS`:** If `$ARGUMENTS` specifies focus areas or already-tracked items to skip (e.g., `skip WI-04 snapshot/restore`), exclude them so the finding budget goes exclusively to unexamined areas.

### Hard Constraints
- **Read-only on code, tests, and config:** Do NOT edit `src/`, `tests/`, `config/`, `pyproject.toml`, `opencode.jsonc`, `AGENTS.md`, or any file other than `docs/work/audits/<YYYY-MM-DD>-codebase-audit.md`. Do NOT create commits or output refactored code blocks.
- **Zero side-effect commands:** Prefer native read-only tools (`read`, `glob`, `grep`) and read-only CLI inspection (`git log`, `wc`). If Ruff is already installed in `.venv`, run `./.venv/bin/ruff check --no-cache --no-fix --select C901 src` (Windows: `./.venv/Scripts/ruff.exe check --no-cache --no-fix --select C901 src`). **Never** run `pytest`, `uv run`, `uv sync`, `just verify`, or any command that writes caches, lockfiles, or data into the repo.
- **Evidence required:** Cite exact file paths, symbol names, line ranges, and LOC counts backed by verified usage (call-site counts via search). Never flag code as dead or single-use without checking callers, dynamic imports, CLI entrypoints, configs, and test fixtures.
- **Materiality floor (no tail-end padding):** Cap each phase at **7 prioritized findings** — fewer is better. Do **not** include cosmetic cleanups, variable renames, or micro-deduplications under ~25 LOC unless they directly unblock a complexity gate or fix a bug. If a phase has fewer material issues, stop early or state *"No material findings."*
- **Net savings & no double-counting:** Report projected **net** LOC reductions after replacement code (unless explicitly marked as measured existing LOC) and flag overlapping findings so savings are never counted twice.
- **Respect intentional complexity:** Do not flag genuine domain logic, typing overloads, framework lifecycle hooks, or abstractions justified by real external boundaries.
- **No ironic bloat:** Only recommend a new CI/linter gate if it replaces an existing soft prose rule or blocks a verified failure mode in this repo. Prefer existing tools over new dependencies.

### Step 0: Scope, Size & Triage (Internal Only — Do Not Dump Raw Logs)
1. Locate agent instruction files (`AGENTS.md`, `CLAUDE.md`, `GEMINI.md`, `.opencode/*`, `.cursor/rules/*`), CI workflows, pre-commit configs, `justfile`, and dependency/linter manifests.
2. Compute a quick footprint: total `src/` LOC vs. `tests/` LOC, top 10 largest source files, top 5 largest test/fixture files (especially `conftest.py`), and `git log -n 50 --stat` churn hotspots. Exclude vendored code, lockfiles, and build artifacts.

### Phase 1: Agent Harness, Boundaries & CI Guardrails
Evaluate feedback loops, mechanical enforcement, and repo hygiene:
1. **Instruction Bloat & Drift:** Flag redundant, contradictory, or stale rules across agent instructions/commands, and prose rules better enforced by deterministic linter/CI checks.
2. **Broken Contracts & Missing Hard Gates:** Identify verified runtime/contract gaps, layer inversions prohibited by `AGENTS.md` or `docs/structure.md`, missing complexity caps, or non-deterministic/repo-mutating verification commands.
3. **Dependency & Packaging Hygiene:** Cross-check manifests against actual imports. Flag heavy, unused, or single-use packages replaceable by stdlib or existing core dependencies. Flag one-off exploratory/spike scripts living inside `src/` that should be evicted rather than maintained.

### Phase 2: Macro Consolidation & Codebase Subtraction (Net-Negative LOC)
Zoom **above** line-level refactoring. Prioritize oversized files, high-churn modules, and cross-module overlap to find opportunities that delete or merge **hundreds of LOC or entire layers**:
1. **Module & Layer Consolidation:** Overlapping abstractions, parallel config/storage/loading paths, pass-through managers, or read paths initializing write/admin stacks.
2. **Oversized Modules & Repeated Flows:** Large files (greater than ~400 LOC) or sibling modules repeating the same data-loading, transformation, or UI-rendering scaffolding that can collapse into a single data-driven or shared pipeline.
3. **Ghost Architecture & Dead Code:** Verified-unreferenced modules, abandoned implementations, stale feature flags, or exploratory spikes polluting `src/`.

### Phase 3: Test Suite Subtraction & Bloat Audit
Inspect `tests/` with the same deletion rigor as `src/`:
1. **Fixture & Harness Bloat:** Oversized `conftest.py` files, duplicated fake-data builders, or complex mock wiring compensating for tightly coupled production code.
2. **Low-Signal & Brittle Tests:** Tests mirroring private implementation details, over-mocking internals, duplicating setup that collapses cleanly via parametrization, or missing assertions / touching real local state.
3. **Redundant Coverage:** Overlapping test files re-verifying identical paths where deleting tests improves suite clarity and speed with zero loss of behavioral coverage.

### Output Format (Write to `docs/work/audits/<YYYY-MM-DD>-codebase-audit.md`)

1. Start with `# Complexity, Consolidation & Harness Audit — <YYYY-MM-DD>`, a 5-row **Repo Footprint** table (`src/` LOC, `tests/` LOC, Test-to-Src ratio, largest source file + LOC, largest test/conftest file + LOC), a 2–3 sentence **Audit verdict**, and a brief **Scope and methodology** note (inspected file counts, read-only checks used, skipped items).
2. For each of Phases 1, 2, and 3, output a table sorted by **Impact (High → Low)** with these exact columns, followed by a brief 3–5 line synthesis (`### Harness assessment` / `### Consolidation assessment` / `### Test-suite assessment`):

| Location | Category | Evidence & Estimated LOC / Layer Reduction | Recommended Consolidation / Gate | Risk |
|---|---|---|---|---|

- **Allowed Categories:** `Instruction Bloat`, `Stale Rule`, `Soft-to-Hard Gate`, `Feedback Friction`, `Dep Bloat`, `Spike Eviction`, `Layer Consolidation`, `Over-Abstraction`, `Pipeline Duplication`, `Dead Code`, `Fixture Bloat`, `Brittle/Redundant Tests`.
- **Risk:** `Low` (internal, isolated), `Medium` (cross-module behavior change), or `High` (core data/state integrity risk).

3. Briefly list **Intentional Complexity Excluded** and **Harness Checks Requiring No New Gate** (max 5 bullets each).
4. End with **Top 3 High-Leverage Consolidations** ranked by **structural simplification and cognitive-load reduction** (not merely smallest/safest tweak). For each, provide:
   1. **Target & Estimated Net Reduction** (modules, layers, fixtures, or approx. LOC removed)
   2. **Why It Matters** (1 sentence on the architectural or agent-comprehension payoff)
   3. **Pre-Action Verification** (exact read-only command to confirm safe execution)

### Handover
After writing `docs/work/audits/<YYYY-MM-DD>-codebase-audit.md`, confirm the saved file path and output a concise 5-line executive summary in chat, then stop.
