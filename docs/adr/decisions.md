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
