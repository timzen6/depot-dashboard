# Implementation Plan: WI-72 — Capital Allocation & Cash Conversion Metrics

**GitHub Issue:** [#72 — `[DATA] Capital Allocation & Cash Conversion Metrics`](https://github.com/timzen6/depot-dashboard/issues/72)
**Pull Request:** [#85 — WI-72: Capital Allocation & Cash Conversion Metrics](https://github.com/timzen6/depot-dashboard/pull/85)
**Date:** 2026-12-09
**Status:** ✅ Implemented & Verified (2026-12-09) — all phases done; full-universe ETL backfilled; 31/31 tests, pre-commit and mypy green. Only the manual `just app` visual walkthrough (Checkpoints 3/4) remains for the user.
**Total Estimated Effort:** **~4.0 – 5.5 hours** (excluding full-universe ETL runtime of ~5–10 min for 358 tickers)

---

## 0. Current State & Empirical Findings (Pre-Implementation Audit)

Before writing code, we audited the codebase and ran a live `yfinance` probe across 25 US, European, and Japanese tickers (`MSFT`, `SPGI`, `GOOG`, `TMO`, `V`, `MUV2.DE`, `SY1.DE`, `UNA.AS`, `ASML.AS`, `ROG.SW`, `NOVO-B.CO`, `ATCO-A.ST`, `SU.PA`, `MC.PA`, `AI.PA`, `8001.T`, `AAPL`, `SAP.DE`, `LSEG.L`, `NESN.SW`, `SNOW`, `CRWD`, `RMS.PA`, `OR.PA`, `LIN`) plus the 358 local annual Parquet files in `data/prod/fundamentals/annual/`.

### What Already Exists
| Area | Existing Implementation | Gap to Close |
|---|---|---|
| Dividends ingestion | `FinancialReport.cash_dividends_paid` (`src/core/domain_models.py:127`) & `map_fundamentals_to_domain` (`src/core/mapper.py:355-362`) | Add `"common stock dividend paid"` alias (observed in 16/20 tickers; mapper currently has plural `"common stock dividends paid"`). |
| Buybacks ingestion | None | Add `repurchase_of_capital_stock` and `net_common_stock_issuance` to `FinancialReport`, `mapper.py`, and `TTMEngine.flow_metrics`. |
| Cash Conversion Ratio | `MetricsEngine.calculate_fundamental_metrics` (`src/analysis/metrics.py:190`) already computes `free_cash_flow / net_income` and Asset Detail (`src/app/views/stock_detail.py:682-701, 1023`) already renders it. | **Bug:** No guard for `net_income <= 0` (77/1,625 local rows have `net_income <= 0`, yielding misleading positive ratios when both FCF and NI are negative, or `inf` on zero). Also missing from the Stock Screener. |
| Payout Ratios | None | Implement `dividend_payout_ratio`, `buyback_payout_ratio`, and `total_payout_ratio` in `MetricsEngine` with `free_cash_flow <= 0` guards (151/1,625 local rows have FCF ≤ 0). |
| Asset Detail UI | `render_quality_data` + `render_quality_chart` (`src/app/views/stock_detail.py`) | Add `Total Payout Ratio` KPI + stacked Dividend/Buyback history tab + update debug reference table. |
| Stock Screener UI | `prepare_screener_snapshot` (`src/app/logic/screener.py`) + `render_stats_table` (`src/app/views/screener.py`) | Add `total_payout_ratio` and `cash_conversion_ratio` columns + formatting/warning styles. |

### Verified `yfinance` Cash Flow Field Names
`src/core/mapper.py:264` transforms `yfinance` row labels via `.str.lower().str.strip()` (spaces preserved, **not** camelCase):

| `yfinance` Raw Index | Lowercased Key in `mapper.py` | Annual Coverage (20-ticker probe) | Quarterly Coverage | Sign Convention |
|---|---|---|---|---|
| `Repurchase Of Capital Stock` | `"repurchase of capital stock"` | 17/20 | 9/20 | Always `<= 0` (outflow) |
| `Common Stock Payments` | `"common stock payments"` | 17/20 (100% identical to above) | 9/20 | Always `<= 0` (outflow) |
| `Net Common Stock Issuance` | `"net common stock issuance"` | 18/20 | 11/20 | Negative = net buyback; Positive = net dilution (e.g. `AI.PA`, `SU.PA`, `ATCO-A.ST`) |
| `Issuance Of Capital Stock` | `"issuance of capital stock"` | 6/20 | 3/20 | Always `>= 0` (inflow) |
| `Cash Dividends Paid` | `"cash dividends paid"` | 19/20 | 11/20 | Always `<= 0` (outflow; 0 positive in 1,625 local rows) |
| `Common Stock Dividend Paid` | `"common stock dividend paid"` | 16/20 | 9/20 | Always `<= 0` (outflow) |

**Key edge case discovered:** `8001.T` (Itochu) leaves `Repurchase Of Capital Stock` and `Common Stock Payments` as `NaN` in FY2023–FY2026 while populating `Net Common Stock Issuance` (`-170.3B JPY`, `-153.9B JPY`, `-100.1B JPY`, `-60.2B JPY`). Storing **both** fields enables clean gross buyback math with a safe fallback to `-net_common_stock_issuance` when gross is `null` and net issuance is negative.

---

## Effort Summary

| Phase | Scope | Primary Files | Est. Effort |
|---|---|---|---|
| **Phase 1** | Domain Model, Mapper & TTM Flow List | `src/core/domain_models.py`, `src/core/mapper.py`, `src/analysis/ttm.py` | **~45 min** |
| **Phase 2** | Polars Metrics Engine & Guards | `src/analysis/metrics.py` | **~60 min** |
| **Phase 3** | Asset Details UI (KPI + Stacked Bar + Debug Table) | `src/app/views/stock_detail.py` | **~60–75 min** |
| **Phase 4** | Stock Screener (Logic + View + Styling) | `src/app/logic/screener.py`, `src/app/views/screener.py` | **~45 min** |
| **Phase 5** | Unit Tests (Mapper, Metrics, Screener) | `tests/test_capital_allocation.py` *(new)* | **~45–60 min** |
| **Phase 6** | Data Refresh, Optional LLM Context & QA | `src/app/logic/llm_context.py`, `just fundamentals`, `just pc`, `just test` | **~20–30 min** (+ ETL wait) |
| **Total** | | | **~4.0 – 5.5 hours** |

---

## Step-by-Step Implementation Guide

### Phase 1: Domain Model, Mapper & TTM Engine (~45 min)

**Goal:** Ingest raw share repurchase and net stock issuance cash flow fields into `FinancialReport` without breaking existing Parquet files.

- [x] **Step 1.1 — Extend `FinancialReport` (`src/core/domain_models.py`)**
  - Around line 127 (under `# Cash Flow`, right after `cash_dividends_paid`), add two optional fields keeping the raw `yfinance` sign convention (consistent with `capital_expenditure` and `cash_dividends_paid`):
    ```python
    cash_dividends_paid: float | None = None
    repurchase_of_capital_stock: float | None = None
    net_common_stock_issuance: float | None = None
    ```

- [x] **Step 1.2 — Map new fields (`src/core/mapper.py`)**
  - In `map_fundamentals_to_domain()` around line 355:
    - Add `"common stock dividend paid"` (singular) to `cash_dividends_paid` lookup keys:
      ```python
      cash_dividends_paid=_get_float(
          row_data,
          [
              "cash dividends paid",
              "common stock dividend paid",
              "dividends paid",
              "common stock dividends paid",
          ],
      ),
      ```
    - Map the two new fields right below `cash_dividends_paid`:
      ```python
      # Note: Yahoo reports buybacks as NEGATIVE outflows (kept raw like Capex/Dividends).
      repurchase_of_capital_stock=_get_float(
          row_data,
          [
              "repurchase of capital stock",
              "common stock payments",
          ],
      ),
      # Negative = net buyback; Positive = net dilution / share issuance.
      net_common_stock_issuance=_get_float(
          row_data,
          [
              "net common stock issuance",
          ],
      ),
      ```

- [x] **Step 1.3 — Register flow metrics in `TTMEngine` (`src/analysis/ttm.py`)**
  - In `TTMEngine.__init__()` (lines 17–28), add `"repurchase_of_capital_stock"` and `"net_common_stock_issuance"` to `self.flow_metrics` (both are cash flow items that accumulate over 4 quarters).
  - Verify `src/etl/pipeline.py` needs **no** changes (`atomic_update` already uses `pl.concat(..., how="diagonal_relaxed")`, so old Parquet rows seamlessly gain `null` for the new columns until refreshed).

- [x] **Checkpoint 1:** Run `uv run python -c "from src.etl.extract import DataExtractor; from src.core.mapper import map_fundamentals_to_domain; from src.core.domain_models import ReportType; e = DataExtractor(); [print(t, [(r.report_date, r.cash_dividends_paid, r.repurchase_of_capital_stock, r.net_common_stock_issuance) for r in map_fundamentals_to_domain(e.get_financials(t), t, ReportType.ANNUAL, 'USD')[:2]]) for t in ['MSFT', '8001.T', 'SY1.DE', 'AI.PA']]"` to confirm live extraction matches expectations.

---

### Phase 2: Polars Metrics Engine & Analytical Guards (~60 min)

**Goal:** Compute capital allocation ratios and harden `cash_conversion_ratio` inside `MetricsEngine.calculate_fundamental_metrics()` (`src/analysis/metrics.py`) using clean, composable Polars expressions.

- [x] **Step 2.1 — Update `required_cols` in `calculate_fundamental_metrics` (`src/analysis/metrics.py:71-98`)**
  - Add `"cash_dividends_paid"`, `"repurchase_of_capital_stock"`, and `"net_common_stock_issuance"` to `required_cols` so `_ensure_schema()` injects typed `Float64` null columns when loading older Parquet files that haven't been refreshed yet.

- [x] **Step 2.2 — Build Capital Allocation & Cash Conversion expressions (`src/analysis/metrics.py:185-194`)**
  - Deviation from plan: added a `Float64` cast on the three raw payout columns first, because all-null (`Null` dtype) columns crash `-col` negation (
  - After `free_cash_flow` is finalized (via `pl.coalesce(pl.col("free_cash_flow"), fcf_calculated)`), compute in a single `.with_columns(...)` pass:
    1. **Harmonized Dividend Outflow (`dividend_outflow_expr`):**
       ```python
       # Outflows are stored as negative in yfinance; take abs() for positive payout magnitude.
       # Guard against positive inflows if an anomalous provider row ever appears.
       dividend_outflow_expr = (
           pl.when(pl.col("cash_dividends_paid") <= 0)
           .then(pl.col("cash_dividends_paid").abs())
           .otherwise(pl.lit(0.0))
       )
       ```
       *(Wait: preserve `null` when `cash_dividends_paid` is `null`! Use `pl.when(pl.col("cash_dividends_paid").is_null()).then(None).when(pl.col("cash_dividends_paid") <= 0).then(pl.col("cash_dividends_paid").abs()).otherwise(0.0)` so we distinguish "not reported / no dividend" from negative outflow.)*
    2. **Harmonized Buyback Outflow (`buyback_outflow_expr`):**
       ```python
       # Prefer gross repurchase_of_capital_stock (always <= 0).
       # Fallback to -net_common_stock_issuance when gross is missing (e.g. 8001.T).
       # Positive net_common_stock_issuance = net dilution -> 0.0 buyback outflow.
       net_buyback_fallback_expr = (
           pl.when(pl.col("net_common_stock_issuance").is_null())
           .then(None)
           .when(pl.col("net_common_stock_issuance") < 0)
           .then(-pl.col("net_common_stock_issuance"))
           .otherwise(0.0)
       )
       buyback_outflow_expr = pl.coalesce(
           pl.when(pl.col("repurchase_of_capital_stock") <= 0)
           .then(pl.col("repurchase_of_capital_stock").abs())
           .otherwise(None),
           net_buyback_fallback_expr,
       )
       ```
    3. **Payout Ratios (guarded by `free_cash_flow > 0`):**
       ```python
       fcf_positive = pl.col("free_cash_flow").gt(0)

       div_payout_expr = (
           pl.when(fcf_positive)
           .then(dividend_outflow_expr / pl.col("free_cash_flow"))
           .otherwise(None)
       )
       buyback_payout_expr = (
           pl.when(fcf_positive)
           .then(buyback_outflow_expr / pl.col("free_cash_flow"))
           .otherwise(None)
       )
       # Total payout is null when FCF <= 0 OR when neither dividend nor buyback is reported.
       # When one component is present and the other is null (e.g., SY1.DE dividend-only, SNOW buyback-only),
       # treat the absent component as 0.0 so Total Payout still computes accurately.
       total_payout_expr = (
           pl.when(
               fcf_positive
               & (dividend_outflow_expr.is_not_null() | buyback_outflow_expr.is_not_null())
           )
           .then(
               (dividend_outflow_expr.fill_null(0.0) + buyback_outflow_expr.fill_null(0.0))
               / pl.col("free_cash_flow")
           )
           .otherwise(None)
       )
       ```
    4. **Hardened Cash Conversion Ratio (guarded by `net_income > 0`):**
       ```python
       cash_conversion_expr = (
           pl.when(pl.col("net_income").gt(0))
           .then(pl.col("free_cash_flow") / pl.col("net_income"))
           .otherwise(None)
       )
       ```
    5. Append aliases:
       - `dividend_payout_ratio`
       - `buyback_payout_ratio`
       - `total_payout_ratio`
       - `cash_conversion_ratio`

- [x] **Step 2.3 — Double-check edge cases** (all verified in `tests/test_capital_allocation.py` + a 60-file real-Parquet spot check: 0 inf/NaN; buyback nulls expected until ETL refresh)
  - `free_cash_flow <= 0` or `null` → all 3 payout ratios are `null`.
  - `net_income <= 0` or `null` → `cash_conversion_ratio` is `null` (while negative FCF with positive Net Income still correctly yields a negative cash conversion ratio — e.g. `-0.30` = company had accounting profit but burned cash!).
  - Dividend-only stock (`SY1.DE`: dividends `-168M`, buybacks `null`, FCF `561M`) → `dividend_payout_ratio = 0.299`, `buyback_payout_ratio = null`, `total_payout_ratio = 0.299`.
  - Buyback-only stock (`SNOW`: dividends `null`, buybacks `-874M`, FCF `1117M`) → `dividend_payout_ratio = null`, `buyback_payout_ratio = 0.782`, `total_payout_ratio = 0.782`.
  - Payout > 100% (`NOVO-B.CO` FY25: dividends `-51.8B`, buybacks `-1.4B`, FCF `29.0B`) → `total_payout_ratio = 1.83` (183%, kept uncapped so overspending FCF is visible).
  - Net dilution (`SU.PA` FY25: gross `null`, net `+39M`, dividends `-2191M`, FCF `4588M`) → `buyback_payout_ratio = 0.0`, `dividend_payout_ratio = 0.478`, `total_payout_ratio = 0.478`.

- [x] **Checkpoint 2:** Spot-check passed — 274 rows from 60 old Parquet files: `dividend_payout_ratio`/`total_payout_ratio` computed (47 nulls = FCF≤0 rows), `cash_conversion_ratio` now null for 12 NI≤0 rows (was inf/misleading), zero inf/NaN.

---

### Phase 3: Asset Details View (`src/app/views/stock_detail.py`) (~60–75 min)

**Goal:** Expose latest **Total Payout Ratio (FCF)** and a historical **Dividend vs. Buyback** stacked bar chart in the existing Quality tab without changing the page's tab hierarchy.

- [x] **Step 3.1 — Display current Total Payout Ratio (FCF) KPI (`render_quality_data`, lines 1014–1058)**
  - Added `show_na` flag to `MetricDisplayInfo`; `total_payout_ratio` + `cash_conversion_ratio` KPIs render `N/A` when the latest value is null (e.g. negative FCF/NI) instead of silently disappearing.
  - Add `MetricDisplayInfo("total_payout_ratio", 100, "%", "Total Payout Ratio (FCF)")` to `metrics_col1` (or `metrics_col2`, keeping both columns balanced at 4 KPIs or 4/3).
  - Check `render_quality_metrics` behavior when `value is None`:
    - Currently `if value is not None:` silently hides the metric. For `total_payout_ratio` (and `cash_conversion_ratio`), consider showing `"N/A"` when `value is None` (e.g., due to negative FCF) or adding an optional caption when latest `free_cash_flow <= 0`, so the user knows *why* no payout ratio is displayed rather than thinking the widget disappeared.
    - Also note: check `latest_fund = df_fund.tail(1)` — if the newest row is a partial/balance-sheet-only row (null revenue/FCF), verify how `render_quality_data` currently handles it (lines 587 filters `revenue.is_not_null()` inside `render_quality_chart`, whereas `render_quality_metrics` uses `df_fund.tail(1)` directly). Filtering `df_fund` consistently or preserving existing behavior should be checked during implementation.

- [x] **Step 3.2 — Add Capital Allocation Stacked Bar Chart (`render_quality_chart`, lines 564–753)**
  - 6 tabs now; new "Capital Allocation" tab = stacked Dividend/Buyback payout % of FCF with 100% FCF reference line + caption for omitted negative-FCF periods; Cash Conversion tab now plots % with a 100% dashed line (was raw decimal).
  - Expand `st.tabs(...)` from 5 tabs to 6 tabs by adding `"Capital Allocation"` right after `"Cash Conversion Ratio"`:
    ```python
    tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs(
        [
            "Capital Efficiency",
            "Margins",
            "Cash Flow",
            "Cash Conversion Ratio",
            "Capital Allocation",
            "M&A Indicators",
        ]
    )
    ```
  - In `with tab5:` (Capital Allocation):
    - Check if `"dividend_payout_ratio"` and `"buyback_payout_ratio"` exist and have at least one non-null value; otherwise render `st.info("Capital allocation data not available (no positive FCF or payout data).")`.
    - Prepare plotting DataFrame via Polars method chaining:
      - Filter rows with `pl.col("total_payout_ratio").is_not_null()` (excludes negative-FCF years).
      - Fill individual null components with `0.0` (so dividend-only or buyback-only years still stack cleanly) and multiply by `100`.
      - `.unpivot(index="date", on=["dividend_payout_ratio", "buyback_payout_ratio"], variable_name="component", value_name="payout_pct")`.
      - Rename values to `"Dividend Payout (%)"` and `"Buyback Payout (%)"`.
    - Render `px.bar(..., x="date", y="payout_pct", color="component", barmode="stack")` using `color_discrete_map={"Dividend Payout (%)": Colors.blue, "Buyback Payout (%)": Colors.teal}` (consistent with `COLOR_SCALE_CONTRAST` in `src/app/views/colors.py`).
    - Add a `100%` reference line (`fig.add_hline(y=100, line_dash="dash", line_color=Colors.amber, annotation_text="100% FCF")`).
    - If any rows in `df_fund` had `free_cash_flow <= 0`, show a short `st.caption(...)` noting that periods with negative/zero FCF are omitted from payout ratios.
  - Also in `tab4` (Cash Conversion Ratio): multiply `cash_conversion_ratio * 100` (or format as `%` consistently with the KPI card in `render_quality_data`, which already multiplies by `100` and displays `%` — currently `tab4` plots raw decimal `0.95` while the KPI shows `95.00%`; aligning `tab4` to `%` + a `100%` dashed line is a small, high-value UX improvement).

- [x] **Step 3.3 — Update Raw Fundamentals Debug Expander (`render_fundamentals_reference`, lines 1336–1387)**
  - Add `"repurchase_of_capital_stock"` and `"net_common_stock_issuance"` to `raw_fundamentals`.
  - Add `"dividend_payout_ratio"`, `"buyback_payout_ratio"`, and `"total_payout_ratio"` to `basic_fundamentals`.
  - Guard with `[c for c in cols if c in df_fund.columns]` or rely on `_ensure_schema` (note: line 1367 currently selects `"goodwill_and_intangible_assets"` which is added by `_ensure_schema`).

- [ ] **Checkpoint 3:** Run `just app`, inspect Asset Detail for `MSFT` (dividends + buybacks), `SY1.DE` (dividend only), `SNOW` (buyback only), `8001.T` (net fallback), and a negative-FCF ticker. *(Manual UI walkthrough — data-level equivalent already verified on the refreshed Parquet lake for all five tickers)*

---

### Phase 4: Stock Screener Logic & View (~45 min)

**Goal:** Expose current **Total Payout Ratio (FCF)** and **Cash Conversion** in the Stock Screener table with clean formatting and subtle visual cues.

- [x] **Step 4.1 — Aggregate new metrics in `prepare_screener_snapshot` (`src/app/logic/screener.py`)** (used `pl.last(...)` as recommended — latest negative-FCF year shows blank, not a stale ratio)
  - In `df_fundamentals_latest` (lines 22–31), add:
    ```python
    pl.last("total_payout_ratio").alias("total_payout_ratio"),
    pl.last("cash_conversion_ratio").alias("cash_conversion_ratio"),
    ```
  - *(Note: Verify whether `df_fundamentals` can contain trailing rows where `revenue` is null; currently `roce`, `ebit_margin`, `net_debt_to_ebit`, `revenue_growth` all use `pl.last(...)` directly. Keep consistent, or filter/drop_nulls per metric with `pl.col(...).drop_nulls().last()` — actually `pl.last(...)` is preferable for `total_payout_ratio` and `cash_conversion_ratio` because if the *latest* year had negative FCF or negative NI, we want `null` rather than silently showing a stale 2-year-old positive ratio!)*

- [x] **Step 4.2 — Render & style columns in `render_stats_table` (`src/app/views/screener.py`)** (💸 Total Payout + 💧 Cash Conv. columns after EBIT Margin, % scaling, warning stylers: payout >100% red, cash conv <80% red / ≥100% green)
  - Scale to percentage in `df_prices_pandas` (lines 199–206):
    ```python
    (pl.col("total_payout_ratio") * 100).round(1).alias("total_payout_ratio"),
    (pl.col("cash_conversion_ratio") * 100).round(1).alias("cash_conversion_ratio"),
    ```
  - Add helper stylers matching existing `color_debt_to_ebit_warning` / `color_pegy_warning` (lines 122–146):
    - `color_total_payout_warning(val: float) -> str`:
      - `pd.isna(val)` → `""`
      - `val > 100.0` → subtle warning (`Colors.light_red` / `Colors.yellow` — returning more cash than FCF generated)
      - otherwise `""`
    - `color_cash_conversion_warning(val: float) -> str`:
      - `pd.isna(val)` → `""`
      - `val < 80.0` → warning (`Colors.light_red` — weak cash conversion)
      - `val >= 100.0` → subtle positive (`Colors.light_green` — strong earnings quality)
      - otherwise `""`
  - Apply both stylers to `styler` (lines 207–224).
  - Add `"total_payout_ratio"` and `"cash_conversion_ratio"` to `column_order` (e.g. right after `"ebit_margin"` or `"fcf_yield"`) and `column_config`:
    ```python
    "total_payout_ratio": st.column_config.NumberColumn(
        "💸 Total Payout",
        format="%.0f%%",
        help="Total shareholder payout (Dividends + Buybacks) as % of Free Cash Flow.",
    ),
    "cash_conversion_ratio": st.column_config.NumberColumn(
        "💧 Cash Conv.",
        format="%.0f%%",
        help="Free Cash Flow / Net Income. Higher indicates stronger earnings quality.",
    ),
    ```

- [ ] **Checkpoint 4:** Open Stock Screener in Streamlit (`just app`), verify sorting, null rendering (blank/`None`, no crash), and conditional coloring across multiple portfolios. *(Manual UI walkthrough — logic-level equivalent verified end-to-end on 25 real tickers via `prepare_screener_snapshot`)*

---

### Phase 5: Unit Tests (~45–60 min)

**Goal:** Add fast, deterministic pytest unit tests (no live `yfinance` calls) covering all new mapping, math, edge cases, and screener integration.

- [x] **Step 5.1 — Create `tests/test_capital_allocation.py`** — 16 tests, all passing (`uv run pytest tests/test_capital_allocation.py -q` → 16 passed; full suite 31 passed)
  - **Mapper tests (`map_fundamentals_to_domain`):**
    1. Maps `Repurchase Of Capital Stock` + `Net Common Stock Issuance` + `Cash Dividends Paid` with raw negative signs preserved.
    2. Falls back to `Common Stock Payments` when `Repurchase Of Capital Stock` is absent.
    3. Maps `Common Stock Dividend Paid` (singular) alias when `Cash Dividends Paid` is absent.
    4. Preserves positive `Net Common Stock Issuance` (dilution) without flipping sign.
  - **MetricsEngine tests (`calculate_fundamental_metrics`):**
    1. Happy path: positive FCF, negative dividends & buybacks → exact `dividend_payout_ratio`, `buyback_payout_ratio`, `total_payout_ratio = div + buyback`, `cash_conversion_ratio = fcf / ni`.
    2. Negative FCF & zero FCF → all 3 payout ratios return `None` (no negative ratios, no `inf`).
    3. Negative `net_income` & zero `net_income` → `cash_conversion_ratio` returns `None` (even if FCF is also negative!).
    4. Positive `net_income` & negative FCF → `cash_conversion_ratio` is negative (valid earnings-quality warning), while payout ratios are `None`.
    5. Fallback from `net_common_stock_issuance < 0` when `repurchase_of_capital_stock` is `None` (`8001.T` pattern).
    6. Positive `net_common_stock_issuance` (dilution) with `repurchase_of_capital_stock` = `None` → `buyback_payout_ratio == 0.0`, does not subtract from dividend payout.
    7. Dividend-only (`buyback = None`) and buyback-only (`dividend = None`) stocks → `total_payout_ratio` equals the non-null component; when *both* are `None` → `total_payout_ratio` is `None`.
    8. Payout > 100% (`total_payout_ratio > 1.0`) is preserved uncapped.
    9. Backwards compatibility: DataFrame missing the two new columns still succeeds via `_ensure_schema()` (yields `None` for buyback ratio, still computes dividend payout).
  - **TTMEngine test (`TTMEngine.calculate_ttm_history`):**
    1. Confirms `repurchase_of_capital_stock_ttm` and `net_common_stock_issuance_ttm` are summed across 4 quarters.
  - **Screener logic test (`prepare_screener_snapshot`):**
    1. Confirms output DataFrame contains `total_payout_ratio` and `cash_conversion_ratio` from the latest fundamental row (including `None` when latest year had negative FCF).

- [x] **Checkpoint 5:** `uv run pytest -q` → **31 passed** (15 existing + 16 new), no regressions.

---

### Phase 6: Optional Consistency, Data Refresh & QA (~20–30 min + ETL runtime)

- [x] **Step 6.1 — Optional: Update LLM Context export (`src/app/logic/llm_context.py`)** *(~5 min)* — added `total_payout_ratio` to `get_fundamentals()` + descriptions for `total_payout_ratio` and `cash_conversion_ratio`
  - Add `"total_payout_ratio"` to `ContextBuilder.get_fundamentals()` selection (line 170–183).
  - Add entries for `"total_payout_ratio"` and `"cash_conversion_ratio"` in `METRIC_DESCRIPTIONS["fundamentals"]` (lines 35–48).

- [x] **Step 6.2 — Refresh Fundamental Data**
  - `uv run qc fundamentals` (131 portfolio tickers) ✅ exit 0.
  - `uv run qc fundamentals --full` ✅ **done** (359 tickers, ~8.5 min, exit 0, log `/tmp/wi72_fundamentals_full.log`): 353/358 annual + quarterly files now carry the new columns. The 5 without (`AHT.L`, `BA`, `LOTB.BR`, `MMC`, `ROG.SW`) had no fundamental data from yfinance this run ("Skipped: No fundamental data found") — old files kept via atomic write, covered in-app by `_ensure_schema`. `just snapshot` skipped (optional; local Parquet lake already refreshed).
  - Final verification on the fully refreshed lake (1,625 annual rows): `repurchase_of_capital_stock` non-null 1,122/1,625 (69%); ratio nulls — dividend 18%, buyback 29%, total 12%, cash conversion 5% (mostly FCF≤0 / NI≤0 guards); **0 inf / 0 NaN** in all four new columns; medians: div 0.42, buyback 0.24, total 0.63, cash conv 1.02.
  - Per-ticker latest values match plan expectations exactly (SY1.DE 0.299 div-only, SNOW 0.782 buyback-only, 8001.T 0.201 net-fallback, SU.PA 0.0 buyback / 0.478 div, NOVO-B.CO 1.833 total, MSFT 0.727 total). Screener integration on 25 real tickers: both columns present, nulls → blank, >100% payouts and negative cash conversion visible.

- [x] **Step 6.3 — Quality Gate**
  - `uv run pre-commit run --all-files` ✅ 10 hooks passed, 0 failures (incl. ruff + ruff-format); `uv run mypy src` ✅ no issues in 62 source files.
  - `uv run pytest -q` ✅ **31 passed** (15 existing + 16 new in `tests/test_capital_allocation.py`).
  - App module import smoke test ✅ (`02_Asset_Detail`, `03_Stock_Screener` import cleanly; styler functions behave correctly on NaN/>100%/<80%/≥100%).
  - [ ] Visual walkthrough of `02_Asset_Detail` and `03_Stock_Screener` in `just app`. *(Only remaining item — manual UI check by the user)*

---

## Risks & Open Design Notes

1. **Parquet Backfill Required:** Existing Parquet files in `data/prod/fundamentals/` do not yet have `repurchase_of_capital_stock` or `net_common_stock_issuance`. `_ensure_schema()` guarantees the app will not crash before re-running ETL, and Dividend Payout Ratio will already work immediately, but Buyback Payout Ratio will remain `null` until `qc fundamentals [--full]` completes.
2. **Gross vs. Net Buybacks (Dilution Visibility):** Using gross `repurchase_of_capital_stock` avoids negative bars in a stacked payout chart, which is standard for FCF allocation visuals. However, for stock-based-compensation-heavy tech companies, gross buybacks can overstate *net* shareholder yield. Because we also store `net_common_stock_issuance`, it is exposed in the raw fundamentals table and can later power a "Net Buyback Yield" or "Dilution" overlay with zero ETL rework.
3. **Annual vs. TTM in Quality Tab & Screener:** Both Asset Detail's Quality tab and the Stock Screener currently source fundamental ratios (`roce`, `ebit_margin`, `cash_conversion_ratio`) from **annual** fundamentals (`dashboard_data.fundamentals`). Keeping the new payout ratios on annual fundamentals matches the existing architecture and avoids sparse quarterly cash flow gaps across European/Japanese tickers (only 11/20 probed tickers had quarterly cash flow statements).
4. **Negative-FCF Row Ordering in Screener:** Using `pl.last("total_payout_ratio")` on `report_date`-sorted annual fundamentals ensures that if a company turned FCF-negative in its *most recent* fiscal year, the screener displays blank/`N/A` rather than silently carrying forward a stale ratio from a prior profitable year.
