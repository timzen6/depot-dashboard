# 🛡️ Quality Core Portfolio X-Ray

![Python](https://img.shields.io/badge/Python-3.11%2B-blue)
![Style](https://img.shields.io/badge/Code%20Style-Ruff-black)
![Type Checker](https://img.shields.io/badge/Type%20Checker-MyPy-green)

> **"From Stock Tickers to Sensors."**
> An industrial-grade data analytics platform simulating high-frequency time-series processing, robust ETL pipelines, and factor-based decision support.

**Quality Core** goes beyond standard portfolio tracking. It serves as a sandbox to demonstrate **Resilient Data Science** principles: Strict schema validation, local-first architecture (Edge computing simulation), and handling data sparsity in time-series (TTM Coalescing).

---

## 📸 The Dashboard

![Dashboard Overview Screenshot](docs/assets/overview_charts.png)

![Dashboard Stock Screener Screenshot](docs/assets/stock_screener_2.png)

---

## 💡 Engineering Deep Dive (Key Challenges)

This project was built to solve complex data engineering problems common in both Finance and Industrial IoT.

### 1. Robust TTM Coalescing Engine 📉
Dealing with mixed-frequency data (Quarterly Reports vs. Annual Reports vs. Daily Prices) is non-trivial.
* **The Challenge:** Calculating "Trailing Twelve Months" (TTM) metrics when data is sparse or reporting periods shift.
* **The Solution:** Implemented a **Coalescing Logic** in Polars that intelligently merges annual and quarterly data.
* **Observability:** Price, fundamentals, and FX freshness rules are defined beside their calculations in the [valuation baseline](src/analysis/valuation_baseline.py) and [FX engine](src/analysis/fx.py), with boundary tests preserving their behavior.

### 2. Shared Historical Valuation References 📊
Dealing with mechanical fair-value estimates and inconsistent reference windows can make cheapness look more precise than the data supports.
* **The Solution:** The shared baseline samples the last valid observation per month over at most five years and publishes P/E and FCF-yield P20/P35/P50/P65/P80 spreads with provenance and reliability checks.
* **Consumer Contract:** Screener, Asset Detail, Reverse DCF, and LLM exports use the reliable model P50; sparse, tied, or invalid history leaves the descriptive median unavailable. Curated Good/Fair anchors never replace that model median, and legacy `_ttm` export keys may reflect annual fallback. Mechanical fair value and Upside are not used.

### 3. Reverse DCF Scenarios & Strict EUR Targets 💶
* **Scenario Comparison:** Single Scenario supports native-currency analysis; independent Scenario A vs. B controls compare native and strict-EUR value per share, Implied P/E, both Year-1 FCF yields, and terminal-value share, with JSON export for both input/result payloads.
* **Provenance & FX Gaps:** Observed TTM/annual and separate annual FCF yields stay currency-comparable; EUR current-price and DCF targets show `N/A` with the explicit reason when FX rates are missing, stale, or unsupported.

### 4. Strict Schema Validation (The Gatekeeper) 🛡️
Financial APIs (`yfinance`) are notoriously unstable—fields disappear or change types.
* **Strategy:** Using **Pydantic** models as a strict anti-corruption layer.
* **Impact:** Data is validated *at ingestion*. Invalid data is rejected with clear logs before it can pollute the analytics layer (Parquet Data Lake). This mimics "Input Validation" in safety-critical industrial controls.

### 5. Custom Factor Strategy Engine 🧠
Instead of relying on black-box metrics, the core logic implements a customizable scoring system.
* **Implementation:** Flexible implementation for strategy factors for highly customizable data-inspired investment approaches.
* **Architecture:** Business logic is strictly separated from the UI logic, allowing factors to be recalculated efficiently.
* **Knowledge Base:** Knowledge about investment approaches can be easily configured and displayed on the start page to always keep the personal "investment north star" at sight.

---

## 🏗 Tech Stack & Architecture

* **Language:** Python 3.11+
* **Package Manager:** [`uv`](https://github.com/astral-sh/uv) (For deterministic builds)
* **Task Runner:** [`just`](https://github.com/casey/just) (Cross-platform recipes, see `justfile`)
* **Core Engine:** **Polars** (High-performance Dataframes)
* **Validation:** **Pydantic** (Domain Modeling)
* **Frontend:** **Streamlit** (MVC Pattern implementation)
* **Storage:** Local Parquet Data Lake (Atomic writes, "Edge-ready")

## Architecture Diagram

![Architecture Diagram](docs/assets/qc_structure.png)

### 📂 Project Structure

A focus on Separation of Concerns (SoC) and modularity:

```text
.
├── config/                 # YAML configs (Declarative Strategy Definitions)
├── data/                   # Local Parquet lake (configured paths)
├── src/
│   ├── analysis/           # Financial Math & Metrics (Pure Functions)
│   ├── app/                # Streamlit UI (View Layer)
│   │   ├── logic/          # Controllers (Bridging UI and Core)
│   │   └── views/          # Reusable UI Components
│   ├── core/               # Domain Models (The Source of Truth)
│   ├── etl/                # Pipeline Logic (Extract -> Validate -> Load)
│   ├── mcp_server/         # Read-only research tools over MCP stdio
│   └── main.py             # CLI Entry Point
├── justfile                # Cross-platform task runner (uv run just --list)
└── pyproject.toml          # Dependency Specification
```

## 🚀 Getting Started

This project uses `uv` for blazing fast dependency management and `just` for task automation.

### Prerequisites

- Python 3.11+
- `uv` (recommended) or `pip`
- `just` works out of the box via `uv run just ...` (bundled as `rust-just` in the dev dependency group). For global convenience: `uv tool install rust-just`

### Installation

Clone & Sync:

```bash
git clone https://github.com/timzen6/depot-dashboard.git
cd depot-dashboard
uv sync  # Installs virtual env and dependencies
```

Run the ETL (Hydrate Data):

```bash
just etl --full  # Fetches data, runs validation pipelines, updates Parquet lake
```

Launch Dashboard:

```bash
just app
```

### Read-Only Research MCP Server

Run `just mcp` (or `uv run python -m src.mcp_server`) to serve universe, stock-context,
and two-step reverse-DCF tools over stdio. The server only reads local Parquet and
landing-page YAML files—never portfolio holdings—and performs no network fetches or writes.
Parquet `mtime` and YAML changes refresh its lazy cache on the next tool call.

Add this server to `opencode.jsonc` (the workspace is the default `cwd`):

```jsonc
{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {
    "servers": {
      "depot-research": {
        "type": "local",
        "command": ["uv", "run", "python", "-m", "src.mcp_server"],
        "cwd": "."
      }
    }
  }
}
```

### 🧰 Common Tasks

Run `uv run just --list` to see all recipes with their descriptions:

```bash
just pc              # pre-commit hooks (ruff, formatting, secret scanning, ...)
just verify          # Ruff, formatting, strict MyPy, and tests
just meta --full     # update asset metadata for all tickers
just etl --full      # metadata + prices + fundamentals ETL
just snapshot        # create market-data and curated-report snapshots
just test            # run pytest
just app             # launch the Streamlit dashboard
just mcp             # serve read-only research tools over MCP stdio
just get-context     # bundle project docs into a Markdown payload (devkit context)
just project-export  # export GitHub Project items to llm_inputs/project_items.json (devkit project-export)
just pr-diff         # pre-commit, then PR diff report against the base branch (devkit pr-diff)
```

### 📄 Annual report extraction
Place PDFs under `data/raw/reports/<ticker>/` and set `MISTRAL_API_KEY` in `.env`.
The recipes install optional extraction dependencies; every stage stops after saving its artifacts.

```bash
just slice-report
just slice-report --ticker V --fy 2026 --pages 59,60,66  # optional manual override
just extract-report --ticker V --fy 2026
just build-curated --ticker V
just verify-curated V --years 2024 2025 2026
```

Inspect slices and evidence under `data/report_slices/`. `build-curated` merges evidence into the
existing ledger offline. It preserves conflicting verified values unless you pass `--overwrite`;
backfilled or replaced values go back for review. `verify-curated` promotes all unverified years
when `--years` is omitted.

#### Golden report curation
Place benchmark PDFs in `data/golden_reports/raw/<TICKER>/`.
Run `just slice-report --golden` and `just extract-report --golden` to populate `data/golden_reports/slices/`.
Run `just build-curated --golden` to create `data/golden_reports/expected/<TICKER>.json`.
Review all 13 values per year against the PDFs, then run `just verify-curated --golden <TICKER>`.
Run `just test-golden` to rebuild offline or `just test-golden-live` to re-extract with the configured LLM.

## 🛠 Quality Assurance

The codebase enforces strict standards to ensure maintainability (simulating a long-term industrial project lifecycle).

```bash
just verify  # Runs Ruff, formatting, strict MyPy, and the default offline test suite
```

## 📝 License

Distributed under the MIT License. See `LICENSE` for more information.
