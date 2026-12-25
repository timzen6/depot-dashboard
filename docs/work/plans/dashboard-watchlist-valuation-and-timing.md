# Dashboard Overhaul: Watchlist, Valuation Baselines, Timing & EUR

## 1. Goal & Scope

Replace mechanical fair-value/upside heuristics with provenance-aware historical P/E and FCF yield baselines, align Startpage ("Calm") and Screener ("Nuanced") workflows around local-currency timing signals and strict EUR price displays, and extend Reverse DCF with dual scenario comparison and strict EUR target outputs. Follow the production slices with an optional offline quality-space clustering experiment in `experiments/`.

**Out of scope:** Rewriting the shared factor engine, portfolio accounting, or core DCF discounting formula (ADR 005); removing analyst targets; altering Parquet storage schemas; adding market-data providers or live notifications; wiring experimental quality scores into production UI or YAML configs.

## 2. Affected Files

- **Completed (PRs 1–6 & Docs/Agent Prep):**
  - Created: `src/analysis/valuation_baseline.py`, `src/app/views/tables.py`, `docs/knowledge/streamlit-visual-patterns.md`, `tests/test_valuation_baseline.py`, `tests/test_dashboard_timing_fx.py`, `tests/test_startpage.py`.
  - Modified: `src/analysis/{metrics,fx}.py`, `src/config/landing_page.py`, `config/landing_page_example.yaml`, `src/app/00_Startpage.py`, `src/app/pages/{02_Asset_Detail,03_Stock_Screener,04_Entry_Analysis,06_Reverse_DCF_Simulation}.py`, `src/app/logic/{data_loader,startpage,screener,entry,dcf,llm_context}.py`, `src/app/logic/stock_detail/__init__.py`, `src/app/views/{startpage,screener,entry,stock_detail,dcf}.py`, `tests/{conftest,test_app_pages,test_valuation_baseline}.py`, `docs/adr/decisions.md`, `docs/knowledge/streamlit-strategy.md`, `AGENTS.md`, `.opencode/agents/planner.md`, `.opencode/commands/plan-feature.md`, `pyproject.toml`, `uv.lock`.
- **Remaining Production Slices (PRs 7–8):**
  - PR 7 (Tolerance band & Calm/Nuanced coloring): `src/analysis/valuation_baseline.py`, `src/app/logic/{startpage,screener}.py`, `src/app/views/{colors,tables,startpage,screener}.py`, `tests/{test_valuation_baseline,test_startpage,test_dashboard_timing_fx}.py`.
  - PR 8 (Reverse DCF & EUR targets): `src/app/pages/06_Reverse_DCF_Simulation.py`, `src/app/logic/dcf.py`, `src/app/views/dcf.py`, `tests/test_dcf.py`, `README.md`.
- **Optional Exploration (PR 9):**
  - Create only under `experiments/` and `docs/work/audits/` (zero `src/` or `config/` edits).

## 3. PR Slices & Implementation Steps

- [x] **PR 1: Shared Valuation Baseline & Independent Provenance** *(Issue #104, PR #105 merged as `684be10`)*
  - Summary: Long-format `DashboardData.valuation_baselines` (`35` columns, `2` rows/ticker), last-valid monthly sampling (`>= 12` months, `>= 2` reports), independent EPS/FCF provenance (`7d` price, `180d` TTM, `430d` annual), asymmetric `GBp` normalization, currency/scale-mismatch diagnostics, and refresh-bound YAML loading.

- [x] **PR 2: Strict Opt-in EUR Conversion & Local Timing Basis** *(Issue #106, PR #107 merged as `025c1f1`)*
  - Summary: Opt-in `strict=True` vector/scalar FX conversion (`<= 7` calendar days backward-as-of, explicit failure reasons), local split-adjusted timing/limit calculations, corridor scaling fix, and strict EUR display defaults across Entry, Screener, and Asset Detail.

- [x] **PR 3: Valuation Consumer Cutover** *(Issue #111, PR #112 merged as `be6b288`)*
  - Summary: Added model-only `reliable_model_references()`, removed mechanical daily `fair_value`/`upside`, and cut over Screener, Asset Detail, Reverse DCF, and numeric/JSON-null LLM valuation exports.

- [x] **PR 4: Simplified Startpage Watchlist & Progressive Details** *(Issue #113, PR #114 merged as `8b335f5`)*
  - Summary: Compact 7-column Startpage payload with `@st.fragment` details (implied EUR anchor prices, model vs. curated history, severe-only `⚠️`), bounded scrolling report tables (`+30d` / `-90d`), provider suffix cleanup, and Streamlit `>= 1.62`.

- [x] **PR 5: Unified Screener Watch/Buylist & Shared Timing Cache** *(Issue #135, PR #136 merged)*
  - Summary: Shared `load_id`-cached ticker timing snapshots without limit-order overhead, revision-bound canonical ticker selection across Screener/Entry/DCF, and positive-denominator guards on selected-row payout and leverage metrics.

- [x] **Prep PR: Living Docs, ADRs 006/007 & Agent Workflow Guardrails**
  - Summary: Codified ADRs 006–007 in `docs/adr/decisions.md`, aligned `docs/knowledge/streamlit-strategy.md` and `AGENTS.md` boundary/hygiene rules, and added empirical cutoff, column-budget, and rolling-compaction checks to `.opencode/`.

- [x] **PR 6: Legacy `landing_page.yaml` Cleanup & Shim Removal** *(Issue #128, PR #129 merged as `429a779`)*
  - Summary: Removed legacy strategy/factor models, unvalidated extra-key compatibility, `has_legacy_alerts`, and the Startpage deprecation banner; cleaned example YAML and retired compatibility tests while preserving watchlist, baseline, and curated-override coverage.
  - Affected: `config/landing_page.yaml` (local), `config/landing_page_example.yaml`, `src/config/landing_page.py`, `src/app/00_Startpage.py`, `tests/{conftest,test_app_pages,test_valuation_baseline}.py`
  - Steps:
    1. Inspect remaining `LandingPageConfig` callers; preserve factor definitions used by Overview, Asset Detail, or Screener, and remove dead `alerts`, `price_alarms`, and Startpage-only `manifest` entries from local `config/landing_page.yaml` and `config/landing_page_example.yaml`.
    2. Delete `has_legacy_alerts`, unvalidated legacy-key detection, and the Startpage deprecation banner.
    3. Remove legacy-alert round-trip and deprecation-banner tests while keeping clean YAML validation and curated-override coverage.
  - Verify: `uv run just verify` and `AppTest` smoke check on `00_Startpage.py` against local config (zero warnings, configured ticker order intact).

- [ ] **PR 7: Valuation Tolerance Band (`elevated`), Calm/Nuanced Coloring & Screener Column Alignment**
  - Affected: `src/analysis/valuation_baseline.py`, `src/app/logic/startpage.py`, `src/app/logic/screener.py`, `src/app/views/colors.py`, `src/app/views/tables.py`, `src/app/views/startpage.py`, `src/app/views/screener.py`, `tests/test_valuation_baseline.py`, `tests/test_startpage.py`, `tests/test_dashboard_timing_fx.py`
  - Steps:
    1. Keep model `Fair` at `P50` (`Good` at `P20` P/E and `P80` FCF yield) and preserve the 35-column `BASELINE_SCHEMA`. Add `elevated` to status values (`good`, `fair`, `elevated`, `outside`, `neutral`).
    2. Classify `(P50, P65]` for model P/E (`[P35, P50)` for model FCF yield) and `(curated_fair, curated_fair * 1.15]` for active curated P/E overrides (`[curated_fair / 1.15, curated_fair)` for curated FCF yield) as `elevated`; assign `outside` only beyond that tolerance bound.
    3. Keep Startpage ("Calm") on 2-color extremes (`good` = green, `outside` = red; `fair`, `elevated`, `neutral` uncolored) and surface the explicit `elevated` status alongside `Fair`-implied EUR prices in the detail fragment.
    4. Align the Screener ("Nuanced") overview with the 9–10 column comparison layout (`Name`/info, strict `EUR Price`, `P/E`, `Med P/E`, `Fwd P/E`, `FCF %`, `ROCE`, `EBIT %`, and timing badges `Valuation Class` / `Tactical Class`) and apply the 5-level empirical model-quantile palette (`<= P20` strong green, `(P20, P35]` soft green, `(P35, P65]` uncolored, `(P65, P80]` amber, `> P80` red; mirrored for FCF yield; uncolored when `neutral`).
  - Verify: `uv run just verify` plus view assertions for all five quantile fills, `1.15x` override boundaries, and transmitted column lists on Startpage and Screener.

- [ ] **PR 8: Reverse DCF FCF Yields, Strict EUR Targets & Scenario A vs. B**
  - Affected: `src/app/pages/06_Reverse_DCF_Simulation.py`, `src/app/logic/dcf.py`, `src/app/views/dcf.py`, `tests/test_dcf.py`, `README.md`
  - Steps:
    1. Keep DCF simulation math in native reporting/trading currency per ADR 005 (`FCF_t = NI_t * CC_t`, `TV = NI_10 * terminal_pe`) and add strict scalar EUR conversions (`FXEngine.convert_amount(..., strict=True)`) for current price and DCF-implied value per share (`N/A` + FX reason on failure).
    2. Add **Observed Current FCF Yield** (`FCF_0 / P_0`) with TTM/annual provenance (and separate annual FCF yield when comparable) to `CurrentStockData`.
    3. Add **Implied FCF Yield @ DCF Value (Y1)** (`FCF_1 / V_DCF`) and **Forward FCF Yield @ Current Price (Y1)** (`FCF_1 / P_0`) to `DCFResult`, returning unavailable on currency mismatch or non-positive denominators.
    4. Add a **Scenario A vs. B** tab alongside **Single Scenario** and **Sensitivity Matrix** with namespaced widget keys, comparing native and strict-EUR value/share, Implied P/E, both Y1 FCF yields, and terminal-value share side by side.
  - Verify: `uv run just verify` and `AppTest` checks on `06_Reverse_DCF_Simulation.py` covering invalid `median_pe`, native vs. strict-EUR outputs (including unsupported FX such as `KRW`), independent Scenario A/B widget state, and yield formulas.

- [ ] **PR 9 (Optional): Exploratory Offline Quality Space & Archetype Clustering**
  - Affected: `experiments/quality_space_exploration.py`, `docs/work/audits/<YYYY-MM-DD>-quality-space-audit.md`
  - Steps:
    1. Explore the 4–5 year annual feature space (`ROCE`, `EBIT` margin level & stability, cash conversion, `Net Debt / EBIT` distress gate, `Payout / FCF` review flag) in Polars under `experiments/`.
    2. Separate missing data from failed criteria, test sensitivity at `n = 4..5`, and compare archetype clusters (*Capital-Light Compounder*, *Serial Acquirer*, *Physical Moat*, *Cyclical*, *Financials/Excluded*) against an additive 0/1/2 score.
    3. Document findings and a go/no-go recommendation in `docs/work/audits/` without touching `src/` or `config/`.
  - Verify: `uv run python experiments/quality_space_exploration.py` and `uv run just check`.

## 4. Verification

- **Automated gate (every PR):** `uv run just verify` (Ruff lint & format, `mypy --strict src`, full `pytest` suite).
- **Focused manual UI checks (`uv run just app`):**
  - *Startpage & Screener (PRs 6–7):* Confirm zero startup deprecation banners; verify `P50..P65` (and `+15%` curated-fair buffer) stays uncolored on Startpage with `elevated` shown in row details, while Screener renders the 9–10 column overview with 5-level empirical quantile fills and stable selection across filters/sorts.
  - *Reverse DCF (PR 8):* Test a USD/EUR ticker and an unsupported-FX ticker (`005930.KS`); verify native math invariance, strict EUR target conversion or explicit FX reasons, and independent Scenario A vs. B controls.
