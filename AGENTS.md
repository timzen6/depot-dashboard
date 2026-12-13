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
- **Read-first strategy:** Gather full context using read-only tools (`read`, `glob`, `grep`, `ls`, `cat`, `git status/diff/log`) before proposing or executing any file edits or write commands. Exhaust read-only investigation before asking for write permissions.
- **Fail-fast on tools & auth:** If an external CLI, login, or platform command (e.g., `gh`, git remote, cloud auth) fails or hangs, retry at most **once**. If it still fails, stop immediately and ask the user for help instead of looping.
- **Clean bash commands:** The bash tool already runs in the repository root — never prepend `cd <path> &&` to commands. Run allowlisted commands directly (e.g. `uv run just check`, `uv run just test`) without chaining (`&&`, `;`) or piping through `tail`/`head`.
- **Git hygiene:**
  - Always use **Conventional Commits** (`feat:`, `fix:`, `chore:`, `docs:`, `refactor:`, `test:`).
  - **Never commit directly to `main`.** All work happens on a feature branch (`feat/<issue>-<slug>`, `fix/<issue>-<slug>`, `chore/<slug>`) and lands via a Pull Request — this includes plan files in `docs/work/plans/`; there is no exception for committing plans to `main`.
  - **Always branch from fresh `origin/main`:** run `git fetch origin main`, then create branches via `git checkout -b <type>/<nr>-<slug> origin/main` — never from a stale local `main` or another feature branch.
  - **Stay on the existing branch for follow-ups:** PR review feedback and follow-up fixes for an open PR/issue go on the existing feature branch and are pushed there — never open a second branch for them.
  - Never run blind `git add .` or `git add -A`. Stage modified files explicitly (`git add <file>`).
  - **Never stage or modify** files inside `docs/work/ideas/` unless the user explicitly asks you to.
- **Verify before finishing:** Always run `uv run just check && uv run just test` after code changes and fix any failures before handing over or opening a PR.

## Core Engineering Conventions

### 1. Polars & Data
- **Mode:** Use **eager execution** (`DataFrame`) by default for readability. Use `LazyFrame` only for `scan_parquet` or heavy aggregations.
- **Style:** Strictly use **method chaining**.
- **Pandas:** Only allowed at the I/O boundary. Convert to Polars immediately.

### 2. Configuration
- Use **pydantic-settings** (`BaseSettings`) in `src/settings.py` for validated configuration (env vars / `.env` files), not ad-hoc dicts.

### 3. Logging
- Use **loguru**, **initialized once** at the application entrypoint (`src/main.py` / app start script). Import and use the logger everywhere — never reconfigure it inside modules.

### 4. File I/O
- **Atomic writes:** Always write to a `.tmp` file and rename it to the target path.
- **Paths:** Use `pathlib.Path`.

### 5. Documentation
- Keep the project overview, architecture, and setup instructions in **README.md** (single doc source). Reference it from instruction files instead of duplicating content. Living architecture docs live in `docs/` (see `docs/README.md`).

### 6. Code Quality
- **Typing:** Strict type hints everywhere (MyPy `strict = true`).
- **Docstrings:** Short docstrings explaining only the *why* and complicated parts — never redundantly restate input/return types that type hints already make clear.
- **Style:** Keep functions pure where possible; prefer a functional style.
- **KISS & YAGNI:** Don't overengineer. Keep solutions as simple as possible and build only what is actually needed — avoid excessive try/catch blocks and defensive checks; let errors surface. Strive for readability over precautions.
- **Suggest refactorings:** When extending a file makes it noticeably more complex, or functionality gets duplicated, proactively **suggest a refactoring** (extract a function, module, or page) instead of piling on more code.

## Optional Streamlit MVC (`src/app/`)

The template ships an **optional** Streamlit UI skeleton in `src/app/`. In pure-Python
projects this whole directory (plus the `ui` extra and `.streamlit/`) can be removed.

- **When to use:** Apply the MVC split when a page actually needs the separation. **Very simple pages can skip MVC** and be implemented in a single file (e.g., directly in the page script).
- **Pages (`src/app/pages/` + entry script `src/app/00_Startpage.py`):** Thin controllers / entrypoints. NO calculation logic — they wire logic to views and stay minimal.
- **Logic (`src/app/logic/`):** Pure-Python data fetching, caching, and processing. No `st.*` calls; returns clean Polars DataFrames or plain data.
- **Views (`src/app/views/`):** Pure UI rendering (Streamlit widgets, Plotly). Receives prepared data; NEVER reads files directly.
- **Organization rule:** simple feature → single file (e.g., `logic/overview.py` + `views/overview.py`); complex feature → subdirectory package with `__init__.py` (e.g., `logic/stock_detail/`).

---

## Project-Specific Rules

- **Project context:** Local High-Conviction Portfolio Dashboard ("Quality Core") — project overview, tech stack, and high-level architecture live in [README.md](README.md); do not duplicate that content here.
- **Architecture:** `src/core/` holds the domain models (source of truth), `src/etl/` the extract → validate → load pipelines, `src/analysis/` pure financial math & metrics, and `src/app/` the Streamlit UI. This repo **uses the Optional Streamlit MVC layout** from the generic section above (`src/app/pages` + `src/app/logic` + `src/app/views`). Declarative strategy definitions live in `config/` (YAML); the local Parquet data lake lives in `data/` (atomic writes). Domain entities & enums: see [docs/domain-model.md](docs/domain-model.md).
- **Finance conventions:**
  - TTM coalescing engine merges mixed-frequency fundamentals (annual + quarterly); stale data is flagged via "data age" (>100 days).
  - Pydantic models are the strict validation / anti-corruption layer at ingestion — yfinance fields are unstable, so validate at the boundary before data reaches the Parquet lake.
  - `adjusted_close` is the primary price field for performance calculations.
  - The `FinancialMetric` enum maps raw API keys to internal standard names.
  - Factor/strategy logic is config-driven (`config/` YAML), not hardcoded.
