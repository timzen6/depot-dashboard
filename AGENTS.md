# AGENTS.md — AI Agent Instructions

Reusable conventions for this Python project template. AI agents (OpenCode, and any
other tool reading this file) must follow these rules. Sections are ordered by importance:
behavioral rules first (they apply to every task), then code conventions, then optional
patterns. Downstream projects: extend the **Project-Specific Rules** section at the bottom
instead of editing the generic rules.

Project overview, tech stack, and layout live in [README.md](README.md) — do not
duplicate that content here.

## AI Collaboration & Git Rules

- **Directness:** Skip pleasantries and apologies. Jump straight into the solution. Do not explain basic Python concepts.
- **Read-first strategy:** Gather full context using read-only tools (`read`, `glob`, `grep`, `ls`, `git status/diff/log`) before proposing or executing any file edits or write commands. Exhaust read-only investigation before asking for write permissions.
- **Fail-fast on tools & auth:** If an external CLI, login, or platform command (e.g., `gh`, git remote, cloud auth) fails or hangs, retry at most **once**. If it still fails, stop immediately and ask the user for help instead of looping.
- **Clean bash commands:** The bash tool already runs in the repository root — never prepend `cd <path> &&` to commands. Run allowlisted commands directly (for example, `uv run just verify`) without chaining (`&&`, `;`) or piping through `tail`/`head`.
- **Git hygiene:**
  - Always use **Conventional Commits** (`feat:`, `fix:`, `chore:`, `docs:`, `refactor:`, `test:`).
  - **Never commit directly to `main`.** All work happens on a feature branch (`feat/<issue>-<slug>`, `fix/<issue>-<slug>`, `chore/<slug>`) and lands via a Pull Request — this includes plan files in `docs/work/plans/`; there is no exception for committing plans to `main`.
  - **Always branch from fresh `origin/main`:** run `git fetch origin main`, then create branches via `git checkout -b <type>/<nr>-<slug> origin/main` — never from a stale local `main` or another feature branch.
  - **Stay on the existing branch for follow-ups:** PR review feedback and follow-up fixes for an open PR/issue go on the existing feature branch and are pushed there — never open a second branch for them.
  - Never run blind `git add .` or `git add -A`. Stage modified files explicitly (`git add <file>`).
  - **Never stage or modify** files inside `docs/work/ideas/` unless the user explicitly asks you to.
- **Verify before finishing:** Always run `uv run just verify` after code changes and fix any failures before handing over or opening a PR.

## Core Engineering Conventions

### 1. Polars & Data
- **Mode:** Use **eager execution** (`DataFrame`) by default for readability. Use `LazyFrame` only for `scan_parquet` or heavy aggregations.
- **Style:** Strictly use **method chaining**.
- **Pandas:** Only allowed at the I/O boundary. Convert to Polars immediately.

### 2. Configuration
- Use **pydantic-settings** (`BaseSettings`) for environment configuration in `src/core/config.py`; keep YAML/domain configuration in `src/config/settings.py`, not ad-hoc dicts.

### 3. Logging
- Use **loguru**, **initialized once** at the application entrypoint (`src/main.py` / app start script). Import and use the logger everywhere — never reconfigure it inside modules.

### 4. File I/O
- **Atomic writes:** Always write to a `.tmp` file and rename it to the target path.
- **Paths:** Use `pathlib.Path`.

### 5. Documentation
- Keep the project overview, architecture, and setup instructions in **README.md** (single doc source). Reference it from instruction files instead of duplicating content. Living architecture docs live in `docs/` (see `docs/README.md`).

### 6. Code Quality
- **Typing:** Strict type hints everywhere (MyPy `strict = true`).
- **Docstrings (Boy-Scout Rule):** Short docstrings explaining only the *why* and non-obvious edge cases — never redundantly restate input/return types.
  For non-trivial modules and large test files, include a brief **module-level docstring** (3–5 lines) stating its purpose, key invariants, and main entry point.
  Apply the **Boy-Scout Rule**: when touching an existing non-trivial file in a PR, add or update its module docstring if missing or stale; do not run standalone repo-wide docstring sweeps.
- **Style:** Keep functions pure where possible; prefer a functional style.
- **KISS & YAGNI:** Don't overengineer. Keep solutions as simple as possible and build only what is actually needed — avoid excessive try/catch blocks and defensive checks; let errors surface. Strive for readability over precautions.
- **Suggest refactorings:** When extending a file makes it noticeably more complex, or functionality gets duplicated, proactively **suggest a refactoring** (extract a function, module, or page) instead of piling on more code.

For optional Streamlit MVC conventions, follow `.opencode/skills/streamlit-mvc/SKILL.md`.

---

## Project-Specific Rules

- **Project context:** Local High-Conviction Portfolio Dashboard ("Quality Core") — project overview, tech stack, and high-level architecture live in [README.md](README.md); do not duplicate that content here.
- **Architecture:** `src/core/` holds the domain models (source of truth), `src/etl/` the extract → validate → load pipelines, `src/analysis/` pure financial math & metrics, and `src/app/` the Streamlit UI. This repo **uses the Optional Streamlit MVC layout** described in `.opencode/skills/streamlit-mvc/SKILL.md` (`src/app/pages` + `src/app/logic` + `src/app/views`). Declarative strategy definitions live in `config/` (YAML); the local Parquet data lake lives in `data/` (atomic writes).
- **Authoritative domain and finance sources:** Domain entities, enums, and price/fundamental schemas live in [`src/core/domain_models.py`](src/core/domain_models.py). Valuation metrics, eligibility rules, and staleness thresholds live in [`src/analysis/valuation_baseline.py`](src/analysis/valuation_baseline.py); consult these sources instead of duplicating finance rules here.
- **Settings override:** YAML/domain configuration uses the Pydantic `BaseModel` classes `AppSettings` and `Config`, loaded through `load_config()` in [`src/config/settings.py`](src/config/settings.py). This explicitly overrides the generic `BaseSettings` convention for YAML-backed settings; environment-only configuration remains in `src/core/config.py`.
- **Finance conventions:** Pydantic models are the strict validation / anti-corruption layer at ingestion — yfinance fields are unstable, so validate at the boundary before data reaches the Parquet lake. Factor/strategy logic is config-driven (`config/` YAML), not hardcoded.
