# Dashboard overhaul: watchlist, P/E levels, timing, and EUR

## 1. Goal & Scope

Replace mechanical fair value and Upside with historical P/E and FCF yield baselines, make the Screener a compact watch/buylist, and give the affected screens consistent timing signals and reliable EUR displays. Follow the core overhaul with a standalone Reverse DCF enhancement and an offline quality-score experiment.

**Current state** — see the [technical audit](../../knowledge/dashboard-valuation-timing-audit.md) for code references and the December 2026 local-data snapshot.

| Area | What the repository does today |
| --- | --- |
| Startpage | `config/landing_page.yaml` supplies ordered tickers, buy/sell threshold alerts, separate price alarms, and Manifest copy. The watchlist uses the Screener snapshot. The portfolio overview also calculates factor exposures; the factor engine has independent callers on Overview, Asset Detail, and Screener. |
| P/E and FCF yield | `src/analysis/metrics.py` prefers split-normalized TTM fundamentals over annual fallbacks. The loader adds mechanical fair value from implied EPS × five-year median P/E; the Screener and Asset Detail calculate separate reference levels. The audited watchlist has 4–5 annual reports per ticker; 12 of 24 names lack raw quarterly FCF. FCF yield uses equity market cap, but current source/age labels track EPS, and the ratios assume matching price/fundamental currency. |
| Screener | A metadata/selection table feeds a wide stats table with payout, cash conversion, debt/EBIT and an EUR sparkline. `src/app/views/screener.py:166–180` resolves saved row indices against the current frame, so changes in the displayed table can select a different ticker. Entry Analysis reuses the helper. |
| Entry Analysis / FX | “Valuation Class” ranks distance from SMA200 over three years; Tactical Class uses the 50-day Z-score. Both run on local prices. The selector has no price, limits default to local currency, and the corridor chart scales percentages twice. `src/analysis/fx.py` permits silent native-value fallback and has no FX age limit; the audit found a four-day maximum lag for available supported rates. |
| Reverse DCF / LLM Context | DCF formats `median_pe` as a float even when it is absent; today the page offers Single Scenario and a two-axis sensitivity matrix (“Multiple Scenarios”). LLM Context needlessly converts `fair_value` and can coerce float columns to strings while substituting `"N/A"`. |

**Out of scope:** Rewriting the factor engine, portfolio accounting or DCF model; removing analyst targets; changing Parquet schemas, adding a data provider, or adding trading/notifications. EUR is the default on affected price displays; unrelated pages and model inputs are outside this pass. The quality score stays offline.

## 2. Affected Files

| Action | Paths |
| --- | --- |
| Create | `src/analysis/valuation_baseline.py`, `tests/test_valuation_baseline.py`, `tests/test_dashboard_timing_fx.py`. |
| Modify: shared data and config | `src/analysis/metrics.py`, `src/analysis/fx.py`, `src/app/logic/data_loader.py`, `src/config/landing_page.py`, `config/landing_page_example.yaml`. The existing local `config/landing_page.yaml` accepts optional overrides and continues to load as-is. |
| Modify: Startpage | `src/app/00_Startpage.py`, `src/app/logic/startpage.py`, `src/app/views/startpage.py`. |
| Modify: Screener, Entry, and stock-detail logic | `src/app/pages/03_Stock_Screener.py`, `src/app/pages/04_Entry_Analysis.py`, `src/app/logic/screener.py`, `src/app/logic/entry.py`, `src/app/logic/stock_detail/__init__.py`, `src/app/views/screener.py`, `src/app/views/entry.py`. |
| Modify: other consumers and Reverse DCF follow-up | `src/app/pages/02_Asset_Detail.py`, `src/app/views/stock_detail.py`, `src/app/logic/llm_context.py`, `src/app/pages/06_Reverse_DCF_Simulation.py`, `src/app/logic/dcf.py`, `src/app/views/dcf.py`, `README.md`. |
| Modify: existing regression coverage | `tests/test_split_normalization.py`, `tests/test_capital_allocation.py`, `tests/test_dcf.py`. |

No file deletions or migration scripts. The scoring experiment has no production file changes.

## 3. Implementation Steps & Checkpoints


1. **Build the shared three-part valuation baseline** (`src/analysis/valuation_baseline.py`, `src/analysis/metrics.py`, `src/app/logic/data_loader.py`, landing-page config).

   - **Quantiles:** For each ticker and metric, use the last trading observation in each available month up to the as-of date, over at most five years. Publish P20/P35/P50/P65/P80, observation count, dates, and distinct underlying report count. Use finite, positive P/E and finite signed FCF yields on valid price/share inputs. Start with P20/P50 as Good/Fair for P/E (lower is better), P80/P50 for FCF yield (higher is better); expose the full spread in tooltips/details. Zero or negative FCF yield can be shown as data but must not earn a favorable status. Surface sparse/tied bands without forcing a color signal.
   - **Diagnostic flags:** Show sustained extreme P/E, depressed or non-positive EPS, sparse/stale price or fundamentals, annual FCF fallback and currency/unit mismatch. Track FCF source and age independently of EPS. Normalize compatible `GBP`/`GBp` units consistently; flag and withhold affected ratios on unresolved differences such as `CPG.L` `USD`/`GBp`. Apart from excluding mathematically invalid or incomparable observations, warnings do not change the sample: no automatic window shortening, log-P/E filters, or EPS-shock exclusions. Spot-check a stable name, persistent rerating, low-EPS year, split, annual-only FCF name and short history. The mapper uses statement dates; this comparison is diagnostic, not a point-in-time backtest.
   - **Curated overrides:** Support optional per-metric Good/Fair pairs for configured core watchlist tickers in `config/landing_page.yaml`. Validate ordering and units (positive P/E, Good ≤ Fair; positive FCF yield thresholds, Good ≥ Fair; document yield units), rationale, and review/expiry date. Show curated and model anchors side by side with the active source; fall back to model levels on expiry. An override cannot make a stale, missing or non-positive P/E—or an incomparable observation—actionable. The full quantile spread remains model-only.

   **Domain implication:** Monthly snapshots smooth daily noise but do not create independent earnings reports. High historical multiples and annual-only yields are useful context with visible caveats. Neither baseline nor override is an intrinsic value or price target.

2. **Add strict FX and preserve the local timing basis** (`src/analysis/fx.py`, `src/app/logic/entry.py`, `src/app/pages/04_Entry_Analysis.py`, `src/app/views/entry.py`). On the strict vector path (`convert_to_target()`, native-copy branch at `:126–132`) and scalar path (`convert_amount()`, `:137–171`), return null with a reason for missing dates/rates, unsupported currencies, or invalid/stale FX. Keep rows and native amounts intact; apply a maximum age of seven calendar days to backward-as-of rates on both paths, with no future-rate lookup. Adopt strict mode on affected EUR displays and exports; leave unrelated portfolio callers on their existing contract. Cover unsupported `AUD`, `CNY`, `INR`, `KRW`, and `SAR` explicitly. Default Entry selector, status, price/SMA charts, and limits to EUR; offer a labeled native display option. Keep SMA200, `dist_200_pct`, 50-day `z_score`, and limit discounts on local split-adjusted prices and convert monetary outputs afterward. Remove all three extra `× 100` operations from the corridor plot (`src/app/views/entry.py:256–295`). Apply strict EUR defaults to the touched Screener and Asset Detail price displays too.

   **Domain implication:** FX changes displayed prices and indicative limit amounts, not the local technical signal or historical fill statistics. Missing or stale FX must never produce an apparently valid EUR quote.

3. **Cut over valuation consumers together.** In `src/app/logic/data_loader.py`, `src/analysis/metrics.py`, `src/app/logic/screener.py` and `src/app/views/stock_detail.py`, replace mechanical `fair_value` and `upside` with the shared reference data. Use the model P50 as the descriptive `median_pe`; leave it unavailable when the reference data are insufficient. Label Asset Detail’s chart bands as current model references. In `src/app/logic/dcf.py::check_terminal_pe()` and `src/app/views/dcf.py:85,173–175`, guard `None`, nonfinite and non-positive medians; display `N/A`, preserve the terminal-P/E calculation, and use a valid sector/default anchor for the input if needed. `src/app/logic/llm_context.py::get_valuations()` stops converting discarded `fair_value`, keeps `pe_ratio_ttm`, `median_pe_ttm` and `fcf_yield` numeric or JSON `null`, and documents that the existing `_ttm` keys may reflect annual fallback. Curated anchors do not replace the DCF/export model median.

   **Domain implication:** Missing history does not invalidate a user-defined DCF scenario. Its implied value premium or discount to the current quote is separate from the obsolete mechanical Upside measure.

4. **Simplify the Startpage and keep legacy YAML loading** (`src/app/00_Startpage.py`, `src/app/logic/startpage.py`, `src/app/views/startpage.py`, `src/config/landing_page.py`). Remove the Manifest/Factor Definitions block, Startpage factor-exposure columns, threshold alerts and price alarms. Keep the shared factor engine, portfolio overview and earnings calendar. Use the configured ticker order as priority; permanently show ticker/name, Price (€), and current P/E **and** FCF yield, each with its Good/Fair anchors, status and diagnostic indicators. Use neutral styling when values are not meaningful. Ignore legacy alert/alarm keys with one brief startup warning; preserve the rest of the YAML and update the example. Do not translate old alerts into overrides.

   **Domain implication:** Priority describes where to spend attention. The two valuation columns give complementary context without replacing that priority or issuing buy/sell alerts.

5. **Make the Screener a unified watch/buylist** (`src/app/logic/screener.py`, `src/app/logic/entry.py`, `src/app/logic/data_loader.py`, `src/app/views/screener.py`, `src/app/views/entry.py`). Share timing computation with Entry; cache the latest ticker-keyed timing and Screener snapshots against loaded data/config freshness so filters only subset the result. Calculate timing without limit-order computations; guard sparse/flat series, zero volatility and nonfinite inputs. Keep universe/sector filters and make the comparison table compact: name, EUR price, current P/E and FCF yield with fundamental statuses, ROCE, and small icon badges for Valuation Class (SMA200 timing) and Tactical Class (50-day Z-score). Give icons accessible text or a legend. Use “Typical Range” instead of timing “Fair Value.” Refactor `key_to_selected_tickers()` (`src/app/views/screener.py:166–180`) to persist canonical ticker symbols across all callers, including Entry and its selector reused by DCF. If using row events, map new events against that render’s row-to-ticker mapping and discard obsolete events; reconcile stored tickers against the visible set on filter/sort changes. For explicit stats selections, show the third table with ticker, total payout/FCF, cash conversion, net debt/EBIT, and a 30-session EUR sparkline, then the existing deeper charts.

   **Domain implication:** Technical timing identifies extension or pullback; it does not validate financial quality. A missing payout ratio with non-positive FCF and a leverage ratio with non-positive EBIT should read as unavailable or not meaningful, never healthy.

6. **Enhance Reverse DCF as a standalone follow-up** (`src/app/pages/06_Reverse_DCF_Simulation.py`, `src/app/logic/dcf.py`, `src/app/views/dcf.py`). Add observed current FCF yield to `CurrentStockData` from `DashboardData.prices`, with its TTM/annual source; show annual FCF yield separately when comparable (`annual FCF ÷ shares ÷ current price`). Add an explicitly defined implied yield to `DCFResult`: Year-1 projected FCF per share ÷ DCF-implied value per share. Label horizon and denominator, and return unavailable for incompatible currencies or invalid denominators. Add a third **Scenario A vs. B** tab with independent growth, margin, exit P/E and other scenario inputs; namespace widget keys and reuse the same simulation for both. Compare value/share, implied P/E and FCF yield, and terminal-value share side by side. Keep Single Scenario and the existing matrix (label it **Sensitivity Matrix**).

   **Domain implication:** Current yield measures cash generation at today’s quote; implied yield measures projected first-year cash generation at the scenario’s modeled price. Comparing the scenarios makes the effect of assumptions visible without mixing them into the sensitivity grid.

7. **Evaluate quality scoring offline.** Prototype transparent 0/1/2 points for profitability, growth and cash generation, with per-category evidence and review suggestions. Test multi-year ROCE and margin averages alongside variance/stability; use distinct annual observations and disclose sample size and reliability with only 4–5 years of history. Test debt as a negative-only net debt/EBIT penalty or hygiene gate (no points for low debt); keep payout as a review flag. Distinguish missing data from failed criteria and suppress ranks below a coverage floor. Compare sensitivity and sector exceptions, especially banks and cyclicals, and report sample scores and a go/no-go recommendation. No scoring UI, config, watchlist sorting or other production wiring.

   **Domain implication:** Business quality, entry price and tactical timing are separate axes. A cheap stock does not earn quality points, and a missing or sector-inappropriate ratio should not produce an apparently precise rank.

## 4. Verification

```sh
uv run pytest tests/test_valuation_baseline.py tests/test_dashboard_timing_fx.py
uv run pytest tests/test_metrics.py tests/test_split_normalization.py tests/test_capital_allocation.py tests/test_dcf.py
uv run just check
uv run just test
uv run just app
```

- **Valuation:** Check exact quantiles, month/as-of boundaries, tied/sparse bands, split continuity, depressed/non-positive EPS, independent FCF provenance, and `GBP`/`GBp` vs. unresolved `CPG.L` mismatch. Confirm extreme P/E warnings leave the window intact. Test override eligibility, ordering, expiry and ineligible current metrics; confirm both metrics and anchors stay visible on the Startpage.
- **Config / Startpage:** Load legacy, new and empty watchlists; verify one deprecation warning for a legacy config, configured order, and preserved portfolio rows and earnings. Confirm the alert, alarm, Manifest and mechanical fair-value displays are gone.
- **FX / timing / selection:** Check both FX paths with EUR, supported rates at seven and eight days old, missing dates, and unsupported currencies. Toggle EUR/native and verify timing classes and limit percentages are unchanged; `5.0` plots as 5%. Sort and filter selected rows on Screener and Entry; selection must never jump to another ticker, and filter changes must reuse the cached timing snapshot. Check badges, selected details and strict EUR price gaps.
- **DCF / LLM Context:** Open and export a ticker with absent, nonfinite or non-positive median P/E; confirm DCF still runs and export metrics are numbers or null. Verify matching scenarios give matching results, editing A does not change B, observed and implied FCF yields match the documented formulas, and Single Scenario and Sensitivity Matrix still work.
- **Offline score:** Review sample sizes, point breakdowns, leverage penalties, missing values, and rank sensitivity to thresholds and alternative stability measures before proposing production use.

## 5. Implementation Log

### Feature 1 — Shared valuation baseline (2026-12-22)

**Status:** Review fixes implemented and verified; manual review pending. Issue: [#104](https://github.com/timzen6/depot-dashboard/issues/104). Draft PR: [#105](https://github.com/timzen6/depot-dashboard/pull/105). Branch: `feat/104-shared-valuation-baseline`. Feature 2 has not been started.

#### Decisions and implementation notes

- `DashboardData.valuation_baselines` is a separate long-format Polars table with two rows per ticker (`pe_ratio` and `fcf_yield`). It contains the full model P20/P35/P50/P65/P80 spread, observation/report counts and dates, current provenance/eligibility, model and curated Good/Fair anchors, active anchors/source, status, and diagnostic flags. Static anchors are not duplicated across daily price rows, and no Parquet schema changed.
- Monthly sampling selects the last **valid** observation for each ticker/metric/month. The five-year lower bound and as-of date are inclusive; quantiles use linear interpolation. Filtering invalid observations before monthly selection means an invalid month-end does not erase an earlier valid observation in that month.
- Model reliability starts at 12 monthly observations and 2 distinct statement dates. Fewer than 30 raw price observations is a separate sparse-price diagnostic. Current prices older than 7 calendar days are ineligible. Fundamental staleness is source-aware: TTM is fresh through 180 days and annual through 430 days; later observations are stale, while `N/A`/unknown sources are missing and ineligible. Tied Good/Fair anchors or a tied P20/P80 spread produce neutral model status. These are initial review thresholds, not statistical guarantees.
- Status values are `good`, `fair`, `outside`, and `neutral`. Non-positive current P/E or FCF yield is neutral; signed FCF yields remain in historical samples. An active curated anchor can be used when the model sample is sparse, provided the current observation is eligible and the curated anchors are positive and not tied. Expiry falls back to model anchors. This curated exception is explicit for manual review.
- Sustained extreme P/E means the last three valid monthly P/E observations are above 100. It is a warning only and does not filter or shorten the sample. Depressed EPS means current positive EPS is below 50% of the historical positive monthly median. Non-positive EPS in the five-year raw history is flagged separately; mathematically invalid non-positive P/E observations are excluded from P/E quantiles.
- EPS and FCF now have independent source, statement date, currency, share count, and age. `annual_fcf_fallback` describes the current FCF observation and remains visible without itself neutralizing an otherwise fresh/eligible annual yield; `mixed_fcf_source_history` separately identifies mixed annual/TTM history. Empty quarterly TTM results safely retain annual fallback. Unenriched raw price input returns an empty baseline rather than failing.
- **GBP/GBp scale decision from local evidence:** GBp prices are divided by 100 and relabelled GBP. Inspected GBp-labelled fundamentals (including RIO.L and SHEL.L) already contain major-unit values, so their numbers are not divided; only their currency label is normalized to GBP. A realistic RIO.L regression prevents the previous 100× distortion.
- Normalized price/annual/quarterly currency sets are compared conservatively. Any unresolved mixed-report conflict marks affected ratios as `mismatch` and nulls them, even when the selected annual row alone appears consistent. CPG.L therefore has null ratios and no actionable baseline rather than silently ignoring its GBp quarterly row.
- A separate `metadata_scale_mismatch` diagnostic covers cases where labels match but numeric scale does not (for example ADR/share-class or statement-currency problems). It requires calculated/metadata P/E and EPS to differ by more than 3× with offsetting log ratios within 0.25. Both current metric statuses become neutral while numbers and history remain visible for review. It does not invent an FX or ADR conversion. These are suspected mismatches, not proven provider errors.
- Curated YAML overrides are restricted to configured watchlist tickers and require positive thresholds, metric-specific ordering, rationale, review date, and expiry date. FCF yield declares `unit: ratio` or `unit: percent`; analysis always uses ratios. Validation errors are surfaced instead of silently discarding the whole watchlist. Legacy alerts/alarms still load and were not translated into overrides; the local `config/landing_page.yaml` was not edited.
- The mechanical `median_pe`/`fair_value` calculation remains in place for existing consumers until the coordinated cutover in feature 3; newly detected currency conflicts can correctly make its input ratios unavailable.
- Maintainability follow-up: keep presentation logic out of `valuation_baseline.py`. If subsequent features add substantially more sampling or diagnostic rules, split pure monthly sampling from eligibility/status classification rather than expanding this module indefinitely.

#### Review fixes (2026-12-23)

- Replaced the single 100-day fundamental cutoff with 180-day TTM and 430-day annual limits in both diagnostics and current eligibility. Boundary tests cover both metrics at 180/181 and 430/431 days, unknown sources, and curated overrides blocked at 181/431 days.
- Vectorized currency conflict detection with Polars `group_by("ticker").agg(pl.col("currency").drop_nulls().unique())`; grouped-set tests preserve the previous conflict/null semantics without iterating over raw price rows in Python.
- Partitioned each monthly metric sample once by ticker. Per-ticker lookup is now O(1), with schema-preserving empty samples and unchanged final ticker/metric ordering.
- Moved `load_landing_page_config()` into each `load_data()` baseline build so override edits are read on cache refresh rather than frozen in `GlobalDataLoader.__init__`. A two-load regression verifies fresh overrides reach the engine.
- Final polish: added optional `valuation_baseline` Good/Fair quantile configuration with validated defaults (`0.20/0.50` P/E and `0.80/0.50` FCF), while keeping the fixed display spread and 35-column schema unchanged. Expanded pipeline/staleness/metadata documentation and removed redundant diagnostic branches.
- Currency cleanup: daily valuation output now drops `currency_annual`, `currency_ttm`, `fundamental_currency_conflict`, and both metric-specific status columns after ratio calculation, exposing one `valuation_currency_status` instead (net four fewer columns). `eps_currency`/`fcf_currency` remain only where needed to preserve independent metric eligibility: ticker-wide mismatch withholds both ratios, while a metric-specific unknown currency withholds only that metric.

#### Local data spot-checks (as of 2026-12-22)

| Case | Observed result |
| --- | --- |
| Stable/reference name — MSFT | P/E has 55 monthly observations from 9 reports; current 23.78 versus model Good/Fair 25.84/33.49, status `good`. FCF yield has 55 observations from 9 reports; current 1.77% versus 2.69%/2.37%, status `outside`, with mixed-source history disclosed. |
| Persistent rerating — TSLA | Annual median P/E rose from 44.74 (2024) to 155.18 (2025) to 376.10 (2026). The sustained-extreme warning remains visible and all 48 valid monthly observations remain in the sample; current status is `outside`. |
| Low-EPS year — AMZN | 2023 median P/E was negative (-477.22). Invalid negative P/E observations are excluded while the valid window is retained: 36 P/E months versus 48 FCF months, with `non_positive_eps_history`. Current negative FCF yield (-1.28%) is neutral. |
| Split continuity — AI.PA | Around the 2024-06-10 1.1 split, P/E moved 31.83 → 31.43 → 31.02 over the surrounding sessions. Around 2026-06-08 it moved 30.13 → 29.89 → 30.44. No mechanical split step appeared. |
| Annual fallback — AI.PA | Both current metrics use annual fundamentals aged 356 days and are eligible under the 430-day limit. P/E 33.26 versus Good/Fair 29.28/30.70 and FCF yield 2.29% versus 3.04%/2.88% are `outside`; FCF keeps `annual_fcf_fallback` visible without a stale flag. |
| Independent annual FCF — MUV2.DE | Current EPS is TTM at 175 days and eligible under the 180-day limit; P/E 10.97 versus Good/Fair 9.63/11.48 is `fair`. FCF is annual at 356 days and eligible under the 430-day limit; yield 6.10% versus 8.98%/6.81% is `outside`, with `annual_fcf_fallback` visible and no stale flag. |
| Short history | CLNX.MC has 7 P/E months from 2 reports and FLTR.L has 1 FCF month from 1 report; both are model-unreliable/neutral. The shortest current core-watchlist P/E sample is AMZN with 36 months, so synthetic short-history tests remain essential. |
| Compatible GBp units — RIO.L | Latest P/E is 9.79 and FCF yield 4.61%, with no scale-mismatch flag. Annual fundamentals at 352 days are eligible under the 430-day limit; both metrics are `outside` their model bands, and FCF retains `annual_fcf_fallback` without a stale flag. |
| Unresolved label conflict — CPG.L | USD prices coexist with annual USD and one GBp quarterly report. Both ratios are null, both baselines are neutral, and `currency_mismatch` is visible. |
| Suspected numeric scale conflicts | TSM and LISP.SW are neutral with `metadata_scale_mismatch`; no automatic conversion was applied. Sixteen tickers across the full local universe received this review flag, so it must remain visibly diagnostic rather than being treated as proof of bad data. |

#### Verification completed

- `uv run pytest tests/test_valuation_baseline.py tests/test_metrics.py tests/test_split_normalization.py` — **81 passed**.
- `uv run just check` — Ruff, formatting, and strict MyPy passed.
- `uv run just test` — **149 passed**. Existing Polars `join_asof` sortedness warnings remain non-fatal and unchanged in scope.
- `timeout 15s uv run just app` — Streamlit started successfully on port 8502; exit 124 was the expected smoke-test timeout.
- Local loader spot-checks loaded 577,076 enriched price rows and produced 770 baseline rows (385 tickers × 2 metrics), including all 24 configured watchlist tickers. No Parquet files were written.

#### Review follow-up verification (2026-12-23)

- `uv run pytest tests/test_valuation_baseline.py tests/test_metrics.py tests/test_split_normalization.py` — **91 passed**, including source-aware boundaries, override staleness, vectorized currency sets, and fresh config loading.
- `uv run just check` — Ruff, formatting, and strict MyPy passed.
- `uv run just test` — **159 passed**.
- Re-ran the full local loader as of 2026-12-22: 770×35 baseline rows in unchanged ticker/metric order. AI.PA, MUV2.DE, and RIO.L are now eligible under their source-specific limits, with annual FCF fallback still disclosed. No Parquet files were written.

#### Final polish verification (2026-12-23)

- `uv run pytest tests/test_valuation_baseline.py tests/test_metrics.py tests/test_split_normalization.py` — **101 passed**, including custom anchor quantiles, fixed display spreads, defaults, bounds, ordering, and loader pass-through.
- `uv run just check` — Ruff, formatting, and strict MyPy passed.
- `uv run just test` — **169 passed**.
- Explicit schema assertion confirmed `BASELINE_SCHEMA` still has **35 columns**.

#### Currency cleanup verification (2026-12-23)

- `uv run pytest tests/test_valuation_baseline.py tests/test_metrics.py tests/test_split_normalization.py` — **104 passed**, including consolidated mismatch and metric-specific unknown-currency cases.
- `uv run just check` — Ruff, formatting, and strict MyPy passed.
- `uv run just test` — **172 passed**.
- Full local loader confirmed all five intermediate columns are absent, 57 daily columns remain, CPG.L still has mismatch/null ratios, and the baseline remains **770×35**.

### Feature 2 — Strict FX and local timing basis (2026-12-23)

**Status:** Review fixes implemented and verified; manual review pending. Issue: [#106](https://github.com/timzen6/depot-dashboard/issues/106). Branch: `feat/106-strict-fx-timing`. Draft PR: [#107](https://github.com/timzen6/depot-dashboard/pull/107). Features 3–7 have not been started.

#### Decisions and implementation notes

- Strict FX is opt-in (`strict=True`); existing portfolio/overview/admin callers retain the legacy native-fallback contract. Strict vector conversion adds `{amount}_EUR_reason`, preserves input row order, rows, and native columns, and never copies a native amount into a failed EUR result. Strict scalar conversion returns `(value, reason)` so the reason remains programmatic rather than log-only.
- Both strict paths use backward-as-of lookup only. A rate exactly seven calendar days old is accepted; eight days is stale. Missing dates/currencies/rate series/rate observations, unsupported currencies, null/nonfinite/non-positive rates, and stale rates return null target values with explicit reasons. `AUD`, `CNY`, `INR`, `KRW`, and `SAR` have explicit unsupported-currency coverage.
- Entry defaults to EUR across the selector, status table, price/SMA charts, and limits, with a labeled native-currency toggle. SMA200, 50-day Z-score, SMA200 distance/rank, drawdown, and historical limit discounts are calculated from local split-adjusted OHLC before monetary conversion. Toggling display currency changes monetary values only. Strict failures display `N/A` and the FX reason.
- The corridor input was already expressed in percentage points. Removed all three extra `× 100` operations, so `5.0` and its P10/P90 corridor render at `5`, not `500`.
- Screener price/fair-value conversion and touched Asset Detail EUR displays/exports are strict. Asset Detail is EUR-first with labeled native captions/tab, strict OHLC conversion, and visible FX gaps. A strict yearly dividend becomes unavailable after any FX failure or when all native components are missing; partial native-null history retains its previous available-sum behavior. LLM valuation/timing exports include FX reason columns; their existing sanitization and mechanical valuation fields remain unchanged for Feature 3.
- Feature 1 remains intact: local verification retained **577,076 × 57** enriched daily rows, **770 × 35** valuation baselines with the exact `BASELINE_SCHEMA`, independent provenance fields, and mechanical `median_pe`/`fair_value`. No Parquet files were written.

#### Local data spot-checks (as of 2026-12-22)

| Case | Observed result |
| --- | --- |
| Supported USD — MSFT | Native close `456.630096 USD` converted to `426.538150 EUR` with no FX reason. |
| Unsupported KRW — 005930.KS | Native close `178,100 KRW` remained intact; strict EUR close was null with `unsupported currency KRW for EUR conversion`. LLM valuation export carried the same reason. |
| Valuation mismatch is independent — CPG.L | USD price converted to `34.328173 EUR`; this FX result does not override Feature 1's separate fundamental-currency mismatch diagnostics. |

#### Verification completed

- `uv run pytest tests/test_dashboard_timing_fx.py tests/test_valuation_baseline.py tests/test_metrics.py tests/test_split_normalization.py` — **139 passed**. The 35 new tests cover both FX paths, seven/eight-day boundaries, missing/future/invalid rates, all required unsupported currencies, row/native preservation, legacy fallback, Entry timing/limit invariance, strict gaps, selector displays, Screener/Asset Detail consumers, actual Plotly corridor values, and review edge cases.
- `uv run just check` — Ruff, formatting, and strict MyPy passed.
- `uv run just test` — **207 passed**. Existing Polars `join_asof` sortedness warnings remain non-fatal and unchanged in scope.
- `timeout 15s uv run just app` — Streamlit started successfully on port 8502; exit 124 was the expected smoke-test timeout.
- Streamlit `AppTest` runtime smoke checks completed without exceptions for Entry with a selected ticker and comprehensive charts, Screener, Asset Detail, LLM Context (automatic and manual selection), and the reused Reverse DCF selector.

#### Review fixes (2026-12-23)

- Yearly dividend aggregation now lives in the existing `src.app.logic.stock_detail` package. Any FX failure makes that year's total unavailable with a visible reason; mixed valid/stale input cannot produce a misleading partial FX sum. Partial native-null/valid-FX history retains its previous available-sum behavior, while an entirely native-null year is unavailable and separately captioned.
- Entry alone excludes metadata tickers without price rows; shared LLM/DCF selectors retain their existing universe. Empty/all-null-date status inputs and empty limit inputs return empty results, and the page shows an informational message instead of subtracting from a missing maximum date. With cleared portfolio filters, local `AppTest` confirmed Entry excludes `AIA.HK`, `FI`, and `PTR` while LLM Context continues to offer them.
- FCF chart date/FX/finite-data guards now run before yield calculations. Latest null, NaN, or infinite yields display `Current: N/A`; nonfinite yield points become gaps. Local ALFA.ST, ASSA-B.ST, ATCO-A.ST, ATCO-B.ST, and JD all rendered successfully with null latest yields.
- Strict scalar conversion accepts a null currency and returns `missing source currency`; Asset Detail keeps a renderable native caption. Non-strict overloads again require a date, while runtime legacy EUR/unsupported-currency early returns still precede date inspection.
- Review-fix verification: **139 focused tests passed**, **207 full-suite tests passed**, strict MyPy/Ruff/formatting passed, and repeated Entry/Asset Detail runtime checks reported no exceptions. Final independent re-review reported no remaining blockers.

#### Pre-merge cleanup (2026-12-23)

- Removed unreachable negative-rate-age branches; backward-as-of lookup and `date <= on_date` continue to guarantee nonnegative ages and reject future-only rates as missing.
- LLM timing exports retain only `close_EUR_reason`; Screener snapshots retain only `close_fx_reason`. Engine-level per-amount diagnostics and strict null behavior are unchanged.
- Asset Detail latest-price captions contain only native values, with one date-specific caption below the metrics row when EUR conversion fails.
- Entry selector/status/limits and Screener stats include their FX reason column only when the displayed rows contain at least one non-null reason. Clean and failing layouts have regression coverage.
- Cleanup verification: `uv run pytest tests/test_dashboard_timing_fx.py` — **35 passed**; `uv run just check` passed; `uv run just test` — **207 passed**. Entry `AppTest` also rendered the limits table without exceptions and omitted `fx_reason` for the clean local selection.

### Feature 3 — Valuation consumer cutover (2026-12-23)

**Status:** Complete and merged. Issue: [#111](https://github.com/timzen6/depot-dashboard/issues/111) is closed. PR: [#112](https://github.com/timzen6/depot-dashboard/pull/112) was squash-merged as `be6b288`. Feature 4 is implemented on `feat/113-simplify-startpage`; Features 5–7 have not been started.

#### Decisions and implementation notes

- Added `reliable_model_references()` as the consumer-side projection of the existing long-format baseline. It exposes the model P20/P35/P50/P65/P80 spread and sample evidence only when `model_reliable` is true and P50 is valid. P/E P50 must be positive; FCF P50 remains signed. No row means the descriptive median is unavailable. The projection contains no curated Good/Fair fields and static anchors are not duplicated onto daily price rows.
- Removed `MetricsEngine.calculate_fair_value_history()` and its loader call. Enriched daily data no longer contains mechanical `median_pe`, `implied_eps`, or `fair_value`; no Parquet schema or migration changed.
- Screener and Startpage now left-join reliable model P/E and FCF P50 references, strictly convert only the close price, and no longer calculate local daily reference quantiles, fair value, or Upside. Startpage received only the minimum compatibility display of model medians; its full redesign remains Feature 4. Legacy `metric: upside` alerts are inactive rather than translated, and the local YAML was not edited.
- Asset Detail receives the current, unfiltered model reference from `DashboardData`. P/E charts label current model P20/P50/P80 lines and disclose the full spread/sample in a caption; the FCF chart uses model P50 instead of a chart-window median. Chart date filters do not change these anchors. Mechanical fair-value traces, metrics, FX conversions, and yearly aggregation were removed while strict EUR/native behavior remains intact.
- Reverse DCF and LLM Context source descriptive median P/E exclusively from reliable model P50. Missing, nonfinite, or non-positive medians display `N/A`; DCF terminal-P/E math is unchanged and the input slider retains a finite positive sector/model/default anchor. Curated anchors do not replace the model median.
- LLM valuation export no longer requires or converts `fair_value`. Its opt-in sanitizer keeps valuation floats numeric and maps null/nonfinite values to JSON `null`; other export categories retain their legacy sanitization. Legacy `_ttm` keys and annual-fallback semantics are documented.

#### Verification completed

- `uv run pytest tests/test_valuation_baseline.py tests/test_dashboard_timing_fx.py` — **87 passed**.
- `uv run pytest tests/test_metrics.py tests/test_split_normalization.py tests/test_capital_allocation.py tests/test_dcf.py` — **124 passed**.
- `uv run just check` — Ruff, formatting, and strict MyPy passed.
- `uv run just test` — **278 passed**, including valuation-export, chart-reference, DCF invalid-median, core-page, and legacy-Upside-alert coverage. Existing Polars `join_asof` sortedness warnings remain non-fatal and unchanged in scope.
- `uv run just verify` — complete quality gate passed with the same **278 tests**.
- Streamlit stayed running for the 15-second startup smoke test on port 8501. The plan's `timeout` executable is unavailable on this macOS environment, so the same timeout was enforced with Python subprocess process-group termination.
- Full local loader spot-check used the currently available **2026-12-23** snapshot: **577,178×54** enriched daily rows, **770×35** baseline rows with two rows per ticker, and 342 reliable model P/E references. Mechanical columns are absent and no Parquet files were written.
- The current local snapshot differs from the plan's earlier 2026-12-22 snapshot. CPG.L annual and quarterly source rows are now all USD, so its former local currency mismatch no longer reproduces; synthetic mismatch/null regression coverage still passes. This is a source-data difference, not a relaxation of the currency checks.

### Feature 4 — Simplified Startpage watchlist (2026-12-23)

**Status:** Implemented and verified; independent review complete with no blockers; manual merge pending. Issue: [#113](https://github.com/timzen6/depot-dashboard/issues/113). Branch: `feat/113-simplify-startpage`. Draft PR: [#114](https://github.com/timzen6/depot-dashboard/pull/114). Features 5–7 have not been started.

#### Decisions and implementation notes

- `prepare_startpage_watchlist()` returns display-ready `StartpageWatchlistData` with one main-table row per configured ticker in YAML priority order, including tickers with missing prices, metadata, or baselines. Latest close uses strict backward-as-of EUR conversion; missing, nonfinite, or non-positive native/converted prices remain null with a visible price note and never fall back to a native value labelled as EUR.
- Current P/E and FCF yield come from the shared baseline rather than separate daily calculations. The main table permanently shows active Good/Fair anchors, anchor source, status, and readable diagnostic flags. Missing baselines receive `missing_valuation_baseline`; missing or ineligible values use neutral status and no favorable styling.
- A collapsed details view shows model and curated Good/Fair anchors side by side, the active source, full P20/P35/P50/P65/P80 spread, observation/report counts and dates, current fundamental source/age, and curated rationale/review/expiry. Main/detail projections and FCF ratio-to-percent conversion live in the logic layer; the view only styles and renders prepared tables.
- Removed Startpage threshold-alert and price-alarm calculations/renderers, the Strategy Manifest/Factor Definitions block, and portfolio factor-exposure calculation/columns. The shared factor engine and its Overview, Asset Detail, and Screener callers are unchanged; portfolio overview rows and recent earnings remain.
- Legacy `alerts` and `price_alarms` payloads remain unvalidated extra keys that no consumer acts on, so even malformed or obsolete entries cannot block the remaining YAML or inject a warning marker. `has_legacy_alerts` detects the actual keys and drives exactly one brief Startpage warning; `model_dump()` round-trips preserve it. Strategy/factor configuration remains parseable for compatibility but is no longer rendered. The example now documents only the watchlist/valuation configuration and legacy behavior; the local `config/landing_page.yaml` was not edited and no alerts were translated into overrides.

#### Review fixes (2026-12-23)

- Independent review found no blockers. Its medium-severity price finding was fixed by validating both native and converted closes as finite and positive, nulling invalid EUR output, and adding explicit diagnostics for null, NaN, zero, negative, infinite, and nonfinite-conversion cases.
- Raw legacy fixtures now use `LandingPageConfig.model_validate()`. The review's injectable/excluded marker concern was removed entirely in favor of actual unvalidated extra keys, with injection and round-trip regression coverage.
- Moved main/detail data preparation into `StartpageWatchlistData` in the logic layer. Added direct neutral-styling and ineligible-FCF value/anchor visibility assertions.
- Final independent re-review confirmed every earlier finding resolved and no remaining correctness blocker or significant regression. Its delivery note about `tests/test_startpage.py` being untracked was stale: the file is tracked in `4bff8b0` and appears as **ADDED** in PR #114.

#### Visual compaction follow-up (2026-12-23)

- Replaced the 16–17-column main watchlist with seven transmitted columns: company emoji, Name, country/sector info, EUR price, current P/E, current FCF yield, and a narrow row-details icon (`⚠️` only for severe diagnostics, blank otherwise). Priority, ticker, active anchors, statuses, sources, and diagnostics are absent from the widget payload, not merely hidden by `column_order`; configured order is preserved internally.
- Good is green and Outside is red. Fair and Neutral intentionally have no fill, with the exact state and reason disclosed in selected-row details. Row selection runs in a fragment and reveals active summaries plus the selected ticker's model/curated history. Ordered ticker identities are tracked and selection clears on reorders/filter changes, including same-count reorders.
- Selected details show Good/Fair marks beside implied EUR prices: current EUR price × anchor P/E ÷ current P/E, or current EUR price × current FCF yield ÷ anchor yield. Neutral/invalid inputs show `—`. `annual_fcf_fallback` and `mixed_fcf_source_history` remain plain informational notes and never trigger warning icons/boxes; severe diagnostics still warn.
- Added requested company symbols for ASSA ABLOY, Geberit, both Atlas Copco classes, ITOCHU, Mettler-Toledo, Thermo Fisher, Henkel, Ingredion, and both Alphabet classes.
- Portfolio Overview and Report Dates now use the full content width in reading order Overview → Reports → Watchlist. Upcoming and recent report tables use plain `st.columns(2)`, stack in the same order on narrow screens, contain only Name and Date, and have a fixed 240px height with vertical scrolling. Upcoming is bounded to today through +30 days; recent is bounded to −90 days through today. Schema-less empty annual data returns both empty states safely.
- Restored predefined company emojis and shared country/sector icons. Missing metadata shows unknown icons rather than appearing to be an ETF.
- Added shared provider-name cleanup at Pydantic ingestion and existing-Parquet load boundaries. After trimming outer whitespace, this removes spaced trailing `N` (Namensaktien) and legacy `I` markers, including the observed `BNR.DE` short name and markers followed by whitespace.
- Extracted reusable table styling/selection helpers and documented the visual lessons in `docs/knowledge/streamlit-visual-patterns.md` as template candidates.
- Raised the declared Streamlit floor to **1.62** in `pyproject.toml` and `uv.lock`, covering fragments and current layout/dataframe APIs. Removed redundant `wrap=` arguments; plain columns retain responsive stacking.

#### Verification completed

- `uv run pytest tests/test_startpage.py tests/test_app_pages.py tests/test_valuation_baseline.py` — **79 passed**, covering configured order, missing/invalid prices, strict FX gaps, neutral diagnostics and styling, active curated/model anchors, empty/new/legacy configs, malformed legacy payloads, marker injection/round-trips, preserved portfolio/earnings, and removed alert/Manifest/factor displays.
- `uv run just verify` — Ruff, formatting, strict MyPy, and **291 tests** passed. Existing Polars `join_asof` sortedness warnings and the Entry `Styler.applymap` deprecation remain non-fatal and unchanged in scope.
- Real local `AppTest` — **24 rows**, configured order preserved, **zero exceptions**, exactly **one** legacy warning, all four legacy factor definitions still loaded, and config round-trip preserved the warning.
- Local data projection — main table **24×56**, each detail table **24×20**, zero null EUR prices, 6 neutral P/E and 8 neutral FCF-yield rows. No Parquet files were written.
- Streamlit startup smoke test passed on port 8501 with process-group termination after 15 seconds.
- Visual follow-up and review hardening: `uv run just verify` passed with **314 tests**, including compact transmitted payloads, applied styles, same-count selection reorders, schema-less annual data, bounded report windows, and trailing suffix whitespace. Real local `AppTest` rendered **28 rows** with exactly seven transmitted watchlist columns, clean `BNR.DE` naming, compact report tables, and correct selected-row historical details. Streamlit startup also passed for 15 seconds on port 8502 (8501 was already in use).
- Requested visual polish: `uv run just verify` passed with **317 tests**. Non-warning watchlist detail cells are blank; severe-diagnostic regressions still produce `⚠️` and warning boxes, with mixed severe/informational flags separated into warnings versus plain notes. The P/E chart removes inline reference labels and places one explanatory caption below the plot. Report tables use a tested fixed 240px scroll height.

### Feature 5 — Unified Screener watch/buylist (2026-12-25)

**Status:** Implemented and verified on `feat/135-unified-screener-watchlist`. Issue: [#135](https://github.com/timzen6/depot-dashboard/issues/135). Draft PR [#136](https://github.com/timzen6/depot-dashboard/pull/136) is pending review and merge.

- The comparison shows strict EUR price, current P/E and FCF yield with shared baseline status colors, ROCE, and timing badges with a text legend. Explicit comparison selections reveal payout/FCF, cash conversion, net debt/EBIT, 30-session EUR sparklines, and the existing historical charts. Non-positive FCF or EBIT leaves the corresponding ratio unavailable.
- Screener and Entry use the same latest timing snapshot. The SMA200 percentile uses each ticker's latest session to anchor a three-year window and requires at least 100 valid distances with variation. Tactical Z requires 50 valid local closes and nonzero volatility. The timing snapshot runs without limit-order computations; EUR conversion leaves all timing values unchanged.
- Ticker-keyed snapshots are cached per enriched data load, so filtering only subsets them. A data/config refresh replaces the cache key. Selection callbacks map rows from the render that emitted the event to ticker symbols, discard obsolete events, and intersect the saved symbols with the visible universe when it changes.
- `uv run just verify` passed with 325 tests covering shared timing, sparse/flat/nonfinite histories, cache reuse and refresh, strict EUR gaps, and selection events across filter and order changes. Streamlit started successfully; local headless checks rendered Screener, Entry, and Reverse DCF with and without a selected ticker.

## 6. Next-Session Handoff

### Verified state (2026-12-25)

- **Feature 1 is complete and merged.** PR [#105](https://github.com/timzen6/depot-dashboard/pull/105) was squash-merged as `684be10641ba4f74eae8a3e0784a3a1bff2afdf3`; issue [#104](https://github.com/timzen6/depot-dashboard/issues/104) is closed.
- **Feature 2 is complete and merged.** PR [#107](https://github.com/timzen6/depot-dashboard/pull/107) was squash-merged as `025c1f19608e26a21458b75561931de00027bd0a`; issue [#106](https://github.com/timzen6/depot-dashboard/issues/106) is closed.
- **Feature 3 is complete and merged.** PR [#112](https://github.com/timzen6/depot-dashboard/pull/112) was squash-merged as `be6b288`; issue [#111](https://github.com/timzen6/depot-dashboard/issues/111) is closed.
- **Feature 4 is complete and merged.** PR [#114](https://github.com/timzen6/depot-dashboard/pull/114) was squash-merged as `8b335f5`; issue [#113](https://github.com/timzen6/depot-dashboard/issues/113) is closed.
- **Feature 5 is implemented and verified; manual review and merge are pending.** Features 6–7 have not been started.
- Feature 3 verification: **87 + 124 focused tests passed**, **278 full-suite tests passed**, `uv run just check` passed, and the 15-second app startup succeeded. The local enriched daily frame remains **577,178×54** and `DashboardData.valuation_baselines` remains **770×35**.
- Feature 4 verification: **79 focused tests passed**, **291 full-suite tests passed**, `uv run just verify` passed, the 15-second app startup succeeded, and real local `AppTest` rendered all 24 configured rows with zero exceptions and one legacy warning.
- Feature 1 contracts preserved:
  - `BASELINE_SCHEMA` has 35 columns, and the baseline table has two rows per ticker (one per metric). Display quantiles stay P20/P35/P50/P65/P80; Good/Fair anchor quantiles default to `0.20/0.50` for P/E and `0.80/0.50` for FCF.
  - EPS and FCF retain independent source, report date, currency, share count, and age. Staleness limits are 7 days for prices, 180 days for TTM, and 430 days for annual fundamentals.
  - Daily valuation output uses one `valuation_currency_status`; `eps_currency` and `fcf_currency` remain for metric-specific eligibility. Ticker-wide mismatch nulls both ratios, while metric-specific unknown currency withholds only the affected ratio.
  - Landing-page config reloads during each baseline build. Existing YAMLs need no `valuation_baseline` or `valuation_overrides` section.
- Feature 2 contracts preserved:
  - Strict FX is opt-in; unrelated legacy callers keep their existing contract. Strict vector outputs include reason columns and strict scalar outputs return `(value, reason)`. Backward rates are valid through seven calendar days, never use future observations, and failed conversions preserve rows/native amounts while nulling only target values.
  - Entry monetary displays default to EUR with a native option. Timing/rank/discount calculations remain on local split-adjusted OHLC and are invariant across the display toggle. Corridor values are percentage points without additional scaling.
- Feature 3 contracts to preserve:
  - `reliable_model_references()` is model-only and reliability-gated. Missing rows mean unavailable medians; curated anchors never substitute for DCF/export/chart model P50. P/E P50 is positive and FCF P50 may be signed.
  - Mechanical daily `median_pe`/`implied_eps`/`fair_value` and mechanical Upside are removed. No Parquet migration is required.
  - Asset Detail references come from the current unfiltered baseline, not the selected chart window. Strict FX gaps and native captions remain intact.
  - LLM valuation metrics are numeric or JSON `null`; other export categories keep their previous sanitization. Legacy `_ttm` keys may reflect annual fallback.
- Feature 4 contracts to preserve:
  - `StartpageWatchlistData` contains logic-prepared main and P/E/FCF detail tables in configured ticker order. Every configured ticker remains visible; native/converted prices must be finite and positive, strict FX/data failures stay null with reasons, and missing or ineligible valuations remain neutral with diagnostics.
  - Main rows transmit only company emoji, Name, country/sector info, strict EUR price, current baseline P/E/FCF yield, and a details icon. Configured order is preserved without a priority column. Selected-row details retain active Good/Fair anchors/source/status/diagnostics, implied EUR anchor prices, and model/curated history; FCF percent conversion occurs only in logic display projections.
  - Good/Outside use green/red metric-cell styling; Fair/Neutral have no fill and remain explicit in details. Informational FCF basis notes never warn; severe diagnostics and price/FX failures do. Selection clears when ordered ticker identities change. Reports follow Overview with fixed-height scrolling Name/Date tables bounded to their labelled windows. Startpage no longer calculates threshold alerts, price alarms, Manifest/factor definitions, or portfolio factor exposures; other factor-engine callers remain unchanged.
  - Provider name suffixes are cleaned after outer-whitespace trimming during metadata validation and existing-Parquet loading. Shared visual helpers and lessons live in `src/app/views/tables.py` and `docs/knowledge/streamlit-visual-patterns.md`.
  - Legacy alert/alarm keys are unvalidated extras ignored by consumers. `has_legacy_alerts` detects actual keys for one Startpage warning and survives config round-trips; other YAML remains validated/preserved. The local `config/landing_page.yaml` was not edited or translated into overrides.
- Pre-existing untracked local config, portfolio, knowledge, task, and scratch files are user work. Do not stage, delete, or overwrite them without an explicit request. The new `docs/knowledge/streamlit-visual-patterns.md` is part of this follow-up. In particular, `config/landing_page.yaml` contains legacy alerts/alarms and must continue loading; do not translate those alerts into overrides.

### Next step

After PR [#136](https://github.com/timzen6/depot-dashboard/pull/136) is merged, start Feature 6 (Reverse DCF enhancement) from a freshly fetched `origin/main`, using the one-feature issue/branch/draft-PR workflow and section 3 step 6.
