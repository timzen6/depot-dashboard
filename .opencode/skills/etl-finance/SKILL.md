---
name: etl-finance
description: Work on src/etl/ pipelines or src/analysis/ financial metrics with validated ingestion, offline tests, safe ratio denominators, and schema-preserving empty Polars DataFrames.
---

# ETL & Financial Analysis

Apply these rules to ETL, yfinance, SEC EDGAR, RSS/HTML ingestion, financial ratios, valuation, FX, and Polars schema work in `src/etl/` or `src/analysis/`.

- **Validate at ingestion:** Validate unstable external payloads with Pydantic at the `yfinance`, SEC EDGAR, or RSS/HTML boundary before mapping them into domain models or Polars. Keep transport and retries outside pure calculations.
- **Test offline:** Use synthetic fixtures or recorded snapshots and write files/Parquet under `tmp_path`. Never make live HTTP requests in `pytest`; mock the client or transport boundary.
- **Guard denominators:** Before ratio division, require a non-null, finite denominator with the domain-required sign (normally `> 0`). Non-positive or non-finite denominators yield `null`, never a misleading signed ratio or inf/NaN.
- **Preserve schemas:** Empty inputs and outputs must produce schema-preserving Polars DataFrames. Test column names, dtypes, and empty height after mappings, aggregations, and joins.
- **Keep boundaries:** Domain entities/schemas live in `src/core/domain_models.py`; valuation baselines and eligibility rules live in `src/analysis/valuation_baseline.py`. Prefer eager Polars with method chaining and never import `src.app` from these layers.
