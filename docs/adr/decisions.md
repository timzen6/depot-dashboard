# Architecture Decision Records (ADR)

## 001. Data Storage: Local Parquet
- **Decision:** Use local Parquet files partitioned by Ticker/Category.
- **Why:** Zero latency, easy generic usage with Polars, no database maintenance overhead.
- **Constraint:** All writes must be ATOMIC (Write Temp -> Rename) to prevent corruption during ETL crashes.

## 002. Data Processing: Polars
- **Decision:** All data transformation via Polars.
- **Why:** Performance on older hardware, clear syntax, strict typing. I want to learn more Polars!
- **Constraint:** No Pandas allowed in ETL layer.

## 003. Source Data: yfinance (Direct)
- **Decision:** Use `yfinance` library directly. Seems good enough.
- **Rejected:** OpenBB (too heavy/unstable for this scope), AlphaVantage (Rate limits).
- **Strategy:** Map raw yfinance dicts immediately to strict Pydantic models.

## 004. Fundamentals Schema: Long Format
- **Status:** **Superseded** by the current wide-format fundamentals schema; see the [domain models](../../src/core/domain_models.py) and [domain model architecture](../domain-model.md).
- **Decision:** Store fundamentals as `[date, metric, value, period]`.
- **Why:** Simplifies aggregation (e.g., TTM calculation) significantly compared to wide tables with changing columns.

## 005. rDCF Guardrails: FCF-based PV, NI-based TV, Cost-of-Equity Reverse Gordon Growth
- **Decision:** In the Reverse DCF tool, Years 1–10 are discounted as **FCF** (`FCF_t = Net_Income_t * CC_t`, CC in constant or linear mode), while the **Terminal Value stays equity-based** (`TV = NI_10 * terminal_pe`). The terminal PE plausibility check (Reverse Gordon Growth, `g_implied = (PE*r - cc_10)/(PE + cc_10)`) uses the **Cost of Equity / hurdle rate** (`discount_rate`) as `r`, not WACC.
- **Why:** CC makes the explicit-period PV honest about cash generation; keeping TV on NI * PE preserves comparability with exit multiples. Using cost of equity in the denominator keeps the check equity-consistent with the NI-based TV.
- **Constraint:** `DCFInputs` CC fields default to `("constant", 1.0, 1.0, 1.0)` so legacy scenario payloads without CC fields remain 100% backward compatible (FCF = Net Income).

## 006. Valuation Context: Provenance-Aware Baselines Over Mechanical Fair Value
- **Decision:** Compute historical `P20/P35/P50/P65/P80` multiples and FCF yields from last-valid monthly observations (up to 5 years) in a dedicated long-format `valuation_baselines` table (`2` rows per ticker) instead of daily `implied_eps * median_pe` fair-value/upside columns. Separate active watchlist anchors (`Good`, `Fair`, and an `elevated` tolerance corridor up to `P65`/`P35` or `1.15x` beyond curated `Fair`) from descriptive model medians (`reliable_model_references()`).
- **Why:** Prevents false-precision price anchoring, avoids duplicating static quantiles across daily price rows, and keeps diagnostic anomalies (sustained high P/E, depressed EPS, annual FCF fallbacks, scale mismatches) visible without silently trimming historical windows.
- **Constraint:** Track EPS and FCF provenance and staleness independently (`7d` price, `180d` TTM, `430d` annual). Normalize `GBp` quotes (`÷ 100`) without rescaling major-unit `GBp` statements, null ratios on unresolved ticker currency conflicts, and keep Reverse DCF, Asset Detail bands, and LLM exports strictly on `model_p50` (curated YAML overrides apply only to watchlist status/anchors through `expiry_date`).

## 007. FX & Timing Separation: Local-Currency Signals with Opt-in Strict EUR Display
- **Decision:** Compute technical timing indicators (`SMA200` percentile rank, `50d Z-score`, drawdown, historical limit-order fill discounts) and native DCF projections on local split-adjusted prices/statements, and convert displayed monetary EUR outputs via `FXEngine(..., strict=True)`.
- **Why:** Currency fluctuations must not distort local market supply/demand levels, technical pullbacks, or operating cash-flow assumptions, while portfolio execution in EUR requires trustworthy converted quotes without silent native-currency fallbacks.
- **Constraint:** Strict vector and scalar conversions use backward-as-of lookup capped at `7` calendar days (no future-rate lookup) and return `(null, reason)` on missing, stale, non-positive, or unsupported currencies while preserving row counts and native values. Legacy portfolio callers retain non-strict behavior unless explicitly migrated.

## 008. Headless Research Services
- **Decision:** `src/research/` owns the local market read and simulation services: ticker universe and configured watchlists, modular stock context, and two-step reverse DCF. Dependencies flow as `core/config/analysis <- research <- app | mcp_server`.
- **Why:** The dashboard and headless callers can share valuation provenance, local timing, and ADR 005 scenario math without pulling in a UI or write pipeline.
- **Constraint:** Research imports neither `streamlit` nor `src.app`, including for typing. Universe and watchlist outputs expose ticker metadata only. Scenario math stays native; EUR quotes and targets are strict FX outputs with failure reasons per ADR 007.

## 009. Curated Annual Backfill and Explicit Time Alignment
- **Decision:** Git-tracked `data/curated/annual/{TICKER}.json` files contain a `reports` list. Each report requires `report_date`, `currency`, `verified`, and thirteen nullable raw primitives: `revenue`, `ebit`, `net_income`, `operating_cash_flow`, `capital_expenditure`, `cash_dividends_paid`, `repurchase_of_capital_stock`, `diluted_average_shares`, `total_assets`, `total_current_liabilities`, `total_equity`, `total_debt`, and `cash_and_equivalents`; `available_from` is optional. Unknown fields and duplicate report dates are rejected.
- **Merge:** Only `verified: true` rows participate. Annual provider and curated rows match by ticker when their report years agree or their report dates are at most seven days apart. Provider values win field-by-field; curated values backfill missing fields and older periods without changing provider Parquet or quarterly TTM inputs. Matched periods with different currency labels are rejected rather than mixed.
- **Alignment:** `period_aligned` joins on `report_date`. `point_in_time` joins on explicit `available_from`, otherwise deterministically on `report_date + 90 days`. The existing ADR 006 five-year `model_p50` baseline path retains its current report-date join; another alignment mode is opt-in and must not silently rebase those anchors.
- **Constraint:** Preserve raw statement signs and full economic share counts across share classes. The ROCE denominator guard returns null for zero, negative, or non-finite capital employed; negative EBIT remains a valid negative return. Payout and cash-conversion denominators must be finite and positive. No ticker-specific excess-cash or other adjustments are implicit in the raw-data contract.
