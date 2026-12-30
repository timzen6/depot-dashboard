# Dashboard & ETL Consolidation (WI-11–WI-15)

## 1. Goal & Scope

Reuse the merged dashboard read boundary, unify portfolio preparation, and simplify Asset Detail rendering. Then fix and consolidate write-side ETL, with test-only cleanup as an optional final slice.

**Out of scope:** Reopening WI-11; changing portfolio accounting, legacy portfolio FX, valuation math, UI layouts, or Parquet schemas; changing snapshot/restore (WI-04), including its existing test. No new dependencies, frameworks, compatibility shims, or fixed LOC targets from the old audit.

## 2. Affected Files

- **Modify:** `src/app/00_Startpage.py`, `src/app/pages/01_Overview.py`, `src/app/logic/{portfolio,startpage}.py`, `src/app/views/{overview,stock_detail}.py`, `src/{main,core/admin_engine}.py`, `tests/{test_app_pages,test_dcf,test_valuation_exports}.py`.
- **Create:** `src/etl/orchestration.py`, `tests/{test_portfolio_preparation,test_stock_detail_views,test_etl_orchestration,valuation_fixtures}.py` (last file optional with WI-15).
- **Delete:** `src/app/logic/etf.py` after moving its sole helper into shared portfolio preparation.

## 3. PR Slices & Implementation Steps

**Already merged — WI-11 (PR #148, `8c4e451`):** `load_dashboard_data()` and the headless `MarketDataset` replaced the competing loaders; `PortfolioReader` is read-only. Keep the existing YAML/generation and subprocess regressions, typed ETF empties, and real-loader AppTests for stock-only and missing ETF YAML. ADR 008 documents the headless dependency direction.

- [x] **PR 1: Share portfolio preparation (WI-12)**
  - Affected: `src/app/00_Startpage.py`, `src/app/pages/01_Overview.py`, `src/app/logic/{portfolio,startpage,etf}.py`, `src/app/views/overview.py`, `tests/{test_portfolio_preparation,test_app_pages}.py`.
  - Steps:
    1. Reuse `get_portfolio_performance()`, `get_portfolio_kpis()`, and the existing ETF weighting helper from one pure preparation path in `logic/portfolio.py`. Pass ETF allocation frames loaded once per page run, not a loader. Return history, KPIs, metadata-enriched latest positions, and typed stock/ETF sector and country exposures. Keep full history (including sold positions), Overview’s stock-only breakdown, and `dashboard.open_tickers` for its market snapshot. Handle no history before joins/conversion; don't add a second cache.
    2. Consume the prepared result in both pages and delete the duplicated prep and six stock/ETF chart concatenations. Compute region labels from original countries in logic via `COUNTRY_REGION_MAP`; retain Overview’s top-12 ETF country grouping and chart formatting in the view. Keep Startpage’s current summary columns (`portfolio_name`, `current`, `current_yoy_dividend`, `latest`, `yoy_return`, `usa_percentage`, `europe_percentage`, `stock_percentage`) and leave watchlist/positions table projections unchanged.
    3. Replace Startpage’s blanket catch-and-skip with explicit unavailable handling for no history or a known missing-start-date configuration; unexpected errors must surface. The old absent-region `.item()` crash is already fixed: retain `0%` for an absent region **only** with a finite positive exposure total, otherwise show unavailable. Keep stock share based on all latest positions and regional share based on stock/ETF exposure; preserve explicit zero weights, partial allocations without rescaling, and the full-value `Unknown` fallback when composition is absent. The 11 checked-in ETF compositions use percent weights and totals within `0.01` percentage points of 100%; keep loader conversion and add no tolerance or residual rule.
  - Verify: `uv run just verify`; exercise 0% Europe (existing AppTest), 0% USA, invalid totals, typed empties, missing/zero/partial ETF weights, and a sold holding retained in history but excluded from open-ticker selections.

- [x] **PR 2: Simplify Asset Detail chart and analyst rendering (WI-13)**
  - Affected: `src/app/views/stock_detail.py`, `tests/test_stock_detail_views.py`.
  - Steps:
    1. Characterize representative chart traces (labels, values, scales, grouped vs. stacked bars, reference lines) and analyst cards before editing. Share only repeated date/metric projection, grouped-bar emission, and common layout defaults in Quality, Growth, and Health. Use small file-local specs/helpers; leave payout, cash conversion, FX, missing-data handling, and valuation-specific transformations explicit. Preserve tab order and units, including native FCF charts versus strict-EUR FCF cards.
    2. Use one PEG/PEGY card loop with the existing `_ratio_label`; keep green `<1.0`/`<1.2`, red `>=2.5`, existing formatting, and `N/A` for missing or non-positive ratios. PR #161 already lowered analyst complexity; don't rewrite unrelated Rule-of-40 or FX logic just to lower the score.
  - Verify: `uv run just verify` and `uv run ruff check --select C901 --config 'lint.mccabe.max-complexity=12' src/app/views/stock_detail.py` (already green on the inspected checkout). Review Asset Detail, FX and capital-allocation regressions.

- [x] **PR 3: Share CLI/Admin ingestion and fix fresh-store price-only selection (WI-14)**
  - Affected: `src/{main,core/admin_engine}.py`, `src/etl/orchestration.py`, `tests/test_etl_orchestration.py`.
  - Steps:
    1. First write an offline regression for default `qc etl` on an empty `tmp_path` store with a portfolio stock, universe-only stock, `EURUSD=X`, and `^TNX`. Default price selection already includes price-only tickers, but missing-only metadata selection omits them and the price filter drops them. Assert exact stage requests and observable price writes without live provider calls.
    2. Share metadata, price and fundamentals orchestration under `src/etl/`, reusing `ETLPipeline`, `ParquetStorage`, and the annual/quarterly layout. Load config once per CLI command and reuse the post-update metadata frame and missing-ticker diagnostics; remove the fundamentals-as-price log. Default CLI metadata/price scope is deduplicated portfolio + configured price-only tickers; `--full` uses `Config.all_tickers` without forcing historical refetch. Standalone fundamentals keeps its default portfolio metadata scope; fundamentals require stock metadata and exclude configured price-only tickers. Keep explicit `qc meta` refresh distinct from missing-only ETL bootstrap, preserve same-day metadata skip and incremental/atomic writes. Leave `just etl`'s explicit metadata refresh intact; it isn't equivalent to direct `qc etl`.
    3. Route Admin through the shared runner without changing its scope (selected system/user portfolio plus existing basic tickers, or one newly added ticker). Pin the existing partial-metadata policy: CLI prices use metadata-backed tickers; Admin still attempts requested prices if some metadata exists, while fundamentals require stock metadata. Use one shared diagnostic path and keep the runner off dashboard/research imports. Avoid touching snapshot/restore command wiring.
  - Verify: `uv run just verify`; cover default/full scopes, stale versus same-day metadata, missing-only bootstrap, fundamentals-only, and Admin scope and annual/quarterly writes on a fresh store. Keep the read-side subprocess test green.

- [ ] **PR 4 (optional): Remove redundant test setup (WI-15)**
  - Affected: `tests/{test_app_pages,test_dcf,test_valuation_exports,valuation_fixtures}.py`.
  - Steps:
    1. Move the two `make_baseline()` factories into one explicitly imported test helper using `BASELINE_SCHEMA` and keyword overrides. Preserve DCF’s `23.0` P50 and exports’ `23.456` precision and provenance values; leave the UI harness separate.
    2. Move the five redundant smoke title assertions into equivalent initial renders before interaction (Startpage watchlist details, Overview stock-only, Asset Detail, Screener, LLM Context). Keep Entry and DCF no-selection starts. Batch the four DCF slider updates once their widgets exist; replace the simulation spy with assertions on exported inputs (both margins, both CC values and linear mode) and a changed rendered result. Retain the granularity assertion.
  - Verify: `uv run just verify`; compare focused `tests/test_app_pages.py` runs and count removed startups/reruns rather than setting a wall-clock requirement.

## 4. Verification

- **Every PR:** `uv run just verify` (Ruff, formatting, strict mypy, pytest). New tests use synthetic fixtures and `tmp_path`, never live providers or the production lake.
- **UI:** In `uv run just app`, compare the same portfolio’s totals and dates on both pages; switch portfolios and time ranges, verify an empty or missing-composition ETF directory doesn't break rendering, and check 0% versus unavailable exposure for non-positive/non-finite totals. In Asset Detail compare chart units and missing values, toggle EUR/native on a ticker with a strict FX gap, and confirm the selected ticker stays stable. No change to ADRs 006–008, existing denominator guards, or table/fragment behavior is expected.
- **CLI:** Check `uv run qc meta --help`, `uv run qc etl --help`, and `uv run qc fundamentals --help`; use the offline test store for ETL behavior, not a live run against local data. Verify FX/Treasury prices exist after the default fresh-store run and have no fundamentals.
