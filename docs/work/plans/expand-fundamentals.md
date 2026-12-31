# Curated 15–20Y Annual Fundamentals, PDF Table Slicer Archive & Dual-Mode Coalescing

## 1. Goal & Scope

Extend `depot-dashboard` with a non-destructive `yfinance` fundamentals ledger and 20-year price/FX audit, a Git-tracked curated annual fundamentals layer (`13` canonical primitives including dividends and share repurchases) merged in Polars right before the metric engine with dual time-alignment (`point_in_time` vs. `period_aligned`), an offline PDF table-slicer archive + evidence-backed LLM extraction CLI, and 15–20Y quality/capital-allocation cycle views across `src/research/`, `src/mcp_server/`, and Streamlit.

**Out of scope:** Paid third-party market-data subscriptions; manual or LLM extraction of quarterly/semi-annual reports; Vector-DB/RAG chunking pipelines; altering active `ADR 006` 5-year `point_in_time` `model_p50` watchlist baselines; importing PDF or LLM libraries inside `src/research/`, `src/app/`, or `src/mcp_server/`.

## 2. Affected Files

- **Create:** `src/core/curated_models.py`, `src/analysis/coalescing.py`, `src/etl/history_audit.py`, `src/etl/pdf_slicer.py`, `src/etl/report_extractor.py`, `data/curated/annual/.gitkeep`, `tests/test_history_audit.py`, `tests/test_curated_coalescing.py`, `tests/test_pdf_extractor.py`.
- **Modify:** `.gitignore`, `pyproject.toml`, `uv.lock`, `justfile`, `README.md`, `docs/adr/decisions.md`, `src/main.py`, `src/core/domain_models.py`, `src/etl/` (fundamentals persistence), `src/analysis/` (metrics/ROCE/time-aligned valuation series), `src/research/{dataset,context,dcf}.py`, `src/mcp_server/server.py`, `src/app/pages/{02_Asset_Detail,06_Reverse_DCF_Simulation}.py`, `src/app/views/{stock_detail,dcf}.py`, `tests/{test_architecture_boundaries,test_research_service,test_mcp_server,test_app_pages}.py`.

## 3. PR Slices & Implementation Steps

- [x] **PR 1: `yfinance` 20Y Price/FX Audit CLI & Non-Destructive Fundamentals Append Ledger**
  - Affected: `src/etl/history_audit.py`, `src/etl/` (fundamentals writer), `src/main.py`, `justfile`, `tests/test_history_audit.py`
  - Steps: 1. Build `just audit-history` in Polars checking 15–20Y price depth, price gaps over 21 calendar days, `GBp`/`GBP`/`.L` 100x spikes, unadjusted split cliffs, FX gaps, and quote-vs-statement currency alignment. 2. Switch `yfinance` fundamentals persistence from full file overwrite to atomic period-preserving upsert (`ADR 001`) with an explicit `--reset-ticker` flag. 3. **Checkpoint:** Run `just audit-history` on the benchmark cohort (`MTD`, `RO.SW`, `SU.PA`, `ASML.AS`, `ATCO-A.ST`, `6861.T`, `8001.T`); pause only if primary-listing price histories show unrecoverable multi-year gaps requiring manual annual price anchors.
  - Verify: `uv run just verify`
  - Status: Implemented and verified on 2026-12-30 (`537` tests). The original `ROG.SW` provider history returned 404/no data; with user approval, `RO.SW` replaced it for the checkpoint. The resulting `MTD`, `RO.SW`, `SU.PA`, `ASML.AS`, `ATCO-A.ST`, `6861.T`, `8001.T` cohort all reported `OK` with 20.0Y depth and aligned currencies.

- [x] **PR 2: Curated Annual Contract (`13` Primitives), Pre-Metric Merge, ROCE/Allocation & Dual-Join (`ADR 009`)**
  - Affected: `.gitignore`, `docs/adr/decisions.md`, `src/core/{curated_models,domain_models}.py`, `src/analysis/` (`coalescing.py` + metrics), `src/research/dataset.py`, `tests/test_curated_coalescing.py`
  - Steps:
    1. Define a lean Git-tracked `data/curated/annual/{TICKER}.json` schema: the `13` required primitives plus `verified: bool` and optional `available_from`; add no speculative fields without a concrete calculation. Run `yfinance` overlap-year calibration checks.
    2. Merge annual rows in Polars before metric calculation with **`yfinance` first**: provider values win whenever they cover a fiscal period; `curated_annual` rows with `verified=True` only backfill older periods or fields missing from `yfinance`. Match by fiscal year or a small report-date tolerance, not exact `report_date` equality, so 52/53-week calendars do not create duplicates. Retain `yfinance` for TTM and wire `mtime` invalidation in `MarketDataset`.
    3. For `point_in_time` alignment, use explicit `available_from` when supplied and otherwise default deterministically to `report_date + 90 days`; old reports need no manual publication dates. Implement `point_in_time` vs. `period_aligned` `join_asof` modes.
    4. Record raw, truthful figures, including full economic share count across share classes for dual-class issuers such as Roche. For ROCE, only return null for zero, negative, or non-finite denominators; defer Keyence excess-cash and other ticker-specific adjustments until actual data inspection. Keep the planned allocation metrics within this raw-data contract and record ADR 009.
  - Verify: `uv run just verify`
  - Status: Implemented and verified on 2026-12-30 (`566` tests). Added the confirmed 13-primitive JSON contract, verified provider-first backfill, overlap calibration diffs, explicit dual-mode joins with ADR 006 defaults preserved, guarded ROCE/allocation ratios, and Streamlit/MCP curated-file invalidation. Matched-currency conflicts are rejected, and curated-only FCF/EPS derivations are covered.

- [x] **PR 3: PDF Financial-Table Slicer Archive & Evidence-Backed LLM Extractor CLI**
  - Affected: `pyproject.toml`, `uv.lock`, `.gitignore`, `justfile`, `README.md`, `src/main.py`, `src/config/settings.py`, `src/core/curated_models.py`, `src/etl/{extraction_models,pdf_slicer,report_extractor,curated_builder,llm_client,snapshot}.py`, `tests/{test_pdf_extractor,test_extract_golden,test_architecture_boundaries}.py`
  - Steps: 1. Isolate PDF/LLM packages in an optional dependency group, exclude `data/report_slices/` from Git while including it in `just snapshot`, and enforce zero PDF/LLM imports in `src/research/` and `src/mcp_server/`. 2. Implement `just slice-report` (bookmark/heading detection + `--pages` override, saving compact 4–10 page table PDFs + SHA-256/page-map manifest). 3. Implement `just extract-report` (structured-output `EvidenceCell` extraction with hard guards against Non-GAAP Core metrics, standalone statements, and convenience-FX columns, writing `verified: false` + terminal `yfinance` calibration diff) and `just verify-curated`.
  - Verify: `uv run just verify`
  - Status: Implemented and verified on 2026-12-31 (`583` tests) using the decoupled v2 workflow. Isolated real-PDF checks passed for `V`, `SU.PA`, `AI.PA`, `MTD`, and `RO.SW`, including extraction, calibration, guarded rebuilds, and byte-identical reconstruction. Local documents place SU Note 19 on p. 377 and AI's ten-year summary on pp. 374–375 (user approved over stale plan citations); manual page overrides were used for V 2022, MTD 2024, and RO.SW 2025 after router inspection. Pure shared schema/transport modules preserve the offline Silver boundary; diluted-share cells accept `SHARES` or statement currency, while monetary FX, acquisition-capex, and negative-gross-debt guards remain strict.

- [ ] **PR 4: Long-Horizon Research/MCP Context (`annual_years<=20`) & 15–20Y Cycle UI Controls**
  - Affected: `src/research/{context,dcf}.py`, `src/mcp_server/server.py`, `src/app/pages/{02_Asset_Detail,06_Reverse_DCF_Simulation}.py`, `src/app/views/{stock_detail,dcf}.py`, `README.md`, `tests/{test_research_service,test_mcp_server,test_app_pages}.py`
  - Steps: 1. Extend `build_stock_context` and MCP `get_stock_context` to support `annual_years` up to `20` and `time_alignment`, exposing provenance, guarded ROCE, and capital-allocation ratios. 2. Add `5Y | 10Y | Max` horizon controls on annual quality/ROCE/allocation charts and a `Point-in-Time (As-Seen)` vs. `Fiscal-Period Aligned` toggle on historical valuation charts in `Asset Detail` while keeping `ADR 006` 5Y `model_p50` baselines intact.
  - Verify: `uv run just verify`

**PR 2–4 guardrails:** Prefer small, pure Polars functions over class hierarchies and wrapper abstractions (including a minimal, functional `coalescing.py`). Keep curated JSON limited to fields consumed by concrete calculations. Write high-signal tests for source precedence, fiscal-year/tolerance matching, dual-join alignment, denominator boundaries, and schema-preserving empty frames rather than exhaustive glue-code or CLI-parsing mocks.

## 4. Verification

- **Automated gate (every PR):** `uv run just verify` (Ruff lint & format, `mypy --strict src`, full `pytest` suite including subprocess import boundary checks).
- **Manual CLI & UI checks:**
  1. Run `uv run just audit-history` across the configured universe and review 15–20Y split/currency health for `.PA`, `.DE`, `.SW`, `.ST`, `.AS`, and `.T` listings.
  2. Keep benchmark PDFs in `data/golden_reports/raw/<TICKER>/`, use `--golden` on `slice-report` and `extract-report` to produce `data/golden_reports/slices/<TICKER>/`, then run `build-curated --golden` to write `data/golden_reports/expected/<TICKER>.json` and inspect the `yfinance` calibration. Review the expected values against the PDFs and promote them via `verify-curated --golden`. Run `just test-golden` for saved evidence and `just test-golden-live` for fresh extraction. The curated snapshot includes the entire golden bundle.
  3. Confirm `uv run just app` renders 15Y ROCE, Margin, Cash-Conversion, Payout, and Dual-Mode P/E charts using verified histories in `data/curated/annual/`.
