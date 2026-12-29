# AGENTS.md — AI Agent Instructions

Reusable conventions for this Python project template. AI agents must follow these rules.
Downstream projects: extend **Project-Specific Rules** at the bottom instead of editing
generic rules.

Project overview, tech stack, and layout live in [README.md](README.md) — do not duplicate
that content here.

## AI Collaboration & Git Rules

- **Directness:** Skip pleasantries and apologies. Jump straight into the solution.
- **Read-first strategy:** Exhaust read-only inspection (`read`, `glob`, `grep`, `ls`, `git status/diff/log`) before proposing or executing writes.
- **Fail-fast on tools & auth:** If an external CLI/auth command (`gh`, git remote) fails or hangs, retry at most **once**, then stop and ask the user.
- **Clean bash commands:** The bash tool runs in the repo root — never prepend `cd <path> &&`. Run allowlisted commands directly (e.g., `uv run just verify`) without chaining (`&&`, `;`) or piping through `tail`/`head`.
- **Git hygiene:**
  - Use **Conventional Commits** (`feat:`, `fix:`, `chore:`, `docs:`, `refactor:`, `test:`).
  - **Never commit directly to `main`** (including plan files in `docs/work/plans/`). Always branch from fresh `origin/main` with `just new-branch <type>/<nr>-<slug>` (the recipe fetches, creates, and pushes the branch via `devkit`).
  - **Stay on the existing branch** for PR review feedback and follow-up fixes.
  - Push commits upstream.
  - Stage files explicitly (`git add <file>`) — never `git add .` or `git add -A`.
- **Verify before finishing:** Run `uv run just verify` after code changes and fix all failures before handing over or opening a PR.

## Core Engineering Conventions

### 1. Polars & Data
- **Mode:** Eager `DataFrame` by default for readability; `LazyFrame` only for `scan_parquet` or heavy aggregations.
- **Style:** Method chaining.
- **Pandas:** Allowed only at external I/O boundaries; convert to Polars immediately. Never convert Polars → Pandas for formatting or logging.

### 2. Configuration & Logging
- **Config:** Typed Pydantic config only — never ad-hoc dicts. Follow the project-specific config entrypoint below.
- **Logging:** Use **loguru**, initialized once at the application entrypoint. Import `logger` everywhere; never reconfigure inside modules.

### 3. File I/O
- **Atomic writes:** Write to a `.tmp` file and atomically rename to the target path.
- **Paths:** Use `pathlib.Path`.

### 4. Code Quality & Anti-Creep
- **Typing:** Strict type hints everywhere (`mypy --strict`). Keep type-only cross-layer imports under `if TYPE_CHECKING:`.
- **Docstrings (Boy-Scout Rule):** Short docstrings stating only *why* and non-obvious invariants (never restate types). Add/update a 3–5 line module docstring only when already touching a non-trivial file.
- **KISS, YAGNI & Subtraction First:** Before adding code, search existing modules to reuse or simplify an existing path. Prefer deleting or consolidating code over adding wrappers, flags, or parallel abstractions. Avoid defensive try/catch blocks that swallow errors.
- **Minimal, Isolated Tests:** Test observable behavior, not private internals. Use `tmp_path` with explicit assertions — never read/write real repo data paths. Keep test-specific helpers local; do not dump single-test fixtures into `tests/conftest.py`.
- **Documentation:** Keep overview/setup in [README.md](README.md) and living architecture docs in `docs/` (`docs/README.md`).

For optional Streamlit MVC conventions, follow `.opencode/skills/streamlit-mvc/SKILL.md`.

---

## Project-Specific Rules

- **Architecture & Boundaries:** `src/core/` holds domain models (source of truth), `src/etl/` extract → validate → load pipelines, `src/analysis/` pure financial math, and `src/app/` the Streamlit MVC UI (`pages` + `logic` + `views`). Never runtime-import `src/app` from `core`, `analysis`, or `etl`. Read/dashboard paths must stay lightweight — never instantiate write/ETL stacks (`AdminEngine`, pipelines) just to read data.
- **Pandas View-Boundary Exception:** Keep `core`, `etl`, `analysis`, and `app/logic` pure Polars. Converting display-ready frames to Pandas is permitted exclusively inside `src/app/views/` for Pandas `Styler` / `st.dataframe()` rendering, subsetting to visible columns before styling.
- **Typed Config & Refresh Lifecycle:** YAML/domain configuration lives exclusively in `src/config/` (`settings.py` for app settings and `landing_page.py` for watchlist/valuation overrides). Reload mutable YAML configs inside data/cache refresh functions (`load_data()`) rather than freezing them in loader `__init__`.
- **No Backwards-Compatibility Shims:** Self-contained hobby project with zero external consumers. Delete superseded code, dead YAML keys, and unused helpers cleanly — do not keep legacy fallbacks or deprecation banners.
- **No Spikes in `src/`:** Exploratory scripts and one-off benchmarks belong in `experiments/`, never inside `src/`.
- **Lean Dependencies:** Do not add runtime packages for tasks solvable with stdlib or Polars.
- **Domain, Finance & Test Hygiene:** Entities/schemas live in [`src/core/domain_models.py`](src/core/domain_models.py); valuation baselines and eligibility rules live in [`src/analysis/valuation_baseline.py`](src/analysis/valuation_baseline.py). Guard non-positive or non-finite denominators before ratio division (returning `null` rather than misleading signs), test schema-preserving empty DataFrames, and freeze transient anomalies spotted in local Parquet snapshots immediately as minimal synthetic `pytest` regressions. Validate unstable yfinance data with Pydantic at the ingestion boundary; keep strategy logic in config/ YAML.
