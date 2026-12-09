# Proposal: Multi-file portfolio config + open-ticker lists for transactional portfolios

**Status:** Implemented 2026-12-01 (both parts). Part 1: `load_portfolios_config()` in `src/config/settings.py`. Part 2: split-aware `PortfolioEngine.get_open_tickers()` (`src/analysis/portfolio.py`), used only for selectable ticker lists. Tests in `tests/test_active_tickers.py`.
**Date:** 2026-12-01

Two related changes to portfolio configuration handling:

1. Load system portfolios from a **directory of YAML files** instead of the single
   `config/portfolios.yaml`.
2. Add an **open-ticker** notion so that, for transactional portfolios, a ticker
   that was bought and then completely sold no longer appears in UI "all tickers" lists.

Decisions already taken (with user):

- Multi-file applies to **system portfolios only**; `config/user_portfolios.yaml`
  (managed/written by the admin UI via `UserPortfolioManager`) stays a single file.
- Open tickers are used for **selectable UI ticker lists only**; ETL data fetching and the
  valuation engine keep using the full historical ticker list.

---

## 1. Multi-file portfolio config

### 1.1 Current state

- `load_config()` (`src/config/settings.py:97-135`) hardcodes
  `portfolios_path = Path("config/portfolios.yaml")` (line 119), reads one file with a
  `portfolios:` root key, and builds `PortfoliosConfig(**portfolios_raw)`.
  Note: the `config_path` parameter of `load_config()` is currently **ignored** for
  portfolios — the path is always relative to CWD.
- `UserPortfolioManager` (`src/core/admin_engine.py:16-62`) loads
  `config/user_portfolios.yaml` separately, merges with system portfolios, skips name
  conflicts, injects `is_editable=True`, and `_dump_portfolios()` writes back only the
  user-owned portfolios to that single file.
- Precedent for directory loading already exists: `ETFLoader.load()`
  (`src/core/etf_loader.py:23-50`) recursively rglobs `*.yaml`/`*.yml` under
  `config/etfs/` and merges entries from all files.

### 1.2 Proposed change

New loader, e.g. `load_portfolios_config(portfolios_dir: Path)` in `settings.py`
(or a small `src/config/portfolio_loader.py`):

1. **Backwards compatibility:** if legacy `config/portfolios.yaml` exists, load it too
   (or require a one-time manual migration — see open questions).
2. `sorted(dir.rglob("*.yaml") + dir.rglob("*.yml"))` for deterministic order; each file
   uses the same `portfolios:` root shape as today (a flat mapping also works if we
   normalize, but one shape is simpler to document).
3. Merge all `portfolios:` dicts into one. **Duplicate portfolio names across files:**
   log an error and skip the later file's entry (mirrors the existing name-conflict
   behavior in `UserPortfolioManager.get_all_portfolios`), or raise — see open questions.
4. Return `PortfoliosConfig(**merged)`.

`load_config()` then calls this loader, deriving the directory from
`config_path.parent / "portfolios"` (default `config/config.yaml` → `config/portfolios/`).

`UserPortfolioManager.get_system_portfolios()` calls `load_config()`, so it picks up
the directory automatically — **no change needed in `admin_engine.py`**.

### 1.3 Touch points

| File | Change |
|---|---|
| `src/config/settings.py` | Replace hardcoded single-file read with `load_portfolios_config()` (~40–60 lines incl. collision handling + logging) |
| `config/portfolios_example.yaml` | Document the directory layout and per-file shape |
| `tests/` | New tests: multi-file merge, duplicate-name handling, legacy-file fallback, empty dir |
| README / docs | Mention `config/portfolios/` layout |

Consumers (`Config.all_tickers`, `Config.portfolio_tickers`, `stock_detail.get_all_tickers`,
`data_loader.py`) are untouched — they only see the merged `PortfoliosConfig`.

### 1.4 Effort & risks

- **Effort: small (~1–2 h incl. tests).**
- Risks: duplicate-name policy; file granularity (one portfolio per file vs. grouped
  files — both work with a plain merge); migration of the existing `portfolios.yaml`.

---

## 2. Open tickers — fully-sold tickers in transactional portfolios

### 2.1 Current state

- `Portfolio.tickers` (`src/config/models.py:55-65`): for `TRANSACTIONAL` it returns
  `positions ∪ transactions` tickers unconditionally. Example from
  `config/portfolios.yaml` (`qc_transact`): JNJ has 4.0 initial shares and a
  `sell 4.0` on 2025-12-08 → net 0, but JNJ is still in `tickers`.
- Consumers of `tickers`:
  - `Config.all_tickers` / `Config.portfolio_tickers` (`src/config/settings.py:63-94`) →
    ETL fetch list in `src/main.py:45,70,89,148` — **needs historical tickers, keep as is**.
  - `src/analysis/portfolio.py:40,102` — price filtering for valuation — **needs
    historical tickers, keep as is**. The engine already computes running `shares`
    per ticker (line 246) and clips negatives (line 251-253); a fully sold ticker ends
    at 0 shares but still appears in the result frame.
  - UI-facing lists — **these are the ones to switch**:
    `src/app/logic/stock_detail/__init__.py:11-14` (`get_all_tickers()`),
    `src/app/logic/data_loader.py:225` (portfolio→tickers dict),
    `src/app/pages/01_Overview.py:169`, `src/app/pages/02_Asset_Detail.py:64,72`.
  - `src/core/admin_engine.py:259,270` — data update per portfolio (uses full list;
    keeping it fetches history for sold tickers too, which is desirable).

### 2.2 Implemented change

`PortfolioEngine.get_open_tickers(portfolio, df_prices)` (`src/analysis/portfolio.py`):
split-aware — it reuses `_get_relevant_splits`, `_add_fractional_share_sales` and
`_apply_splits`, so a position that was bought and completely sold is excluded even
when a split/consolidation is involved (real case: UNA.AS, 9:8 consolidation on
2025-12-09: 10 + 46 bought → 49.78 after split → 0.78 fraction sold off → sell of 49
closes the position; a config-level net without splits would wrongly report 7 shares
and keep it "active"). Non-transactional portfolios return `portfolio.tickers`.

Used **only for selectable ticker lists** (the underlying datasets are not filtered):

- `src/app/logic/data_loader.py` → `portfolio_dict` (display name → open tickers) is
  built with `get_open_tickers(p, dashboard_data.prices)`. This feeds the portfolio
  filters of the screener, entry analysis, LLM context and DCF pages.
- `src/app/pages/02_Asset_Detail.py` → the "Select Ticker" options come from
  `portfolio_dict` / the union of its values.

`01_Overview.py` keeps the full `portfolio.tickers` for the performance charts and
positions table (closed positions matter for PnL); only the Market Fundamentals /
Strategy Factor tables below use `get_open_tickers`. Likewise `Config.all_tickers`
(ETL fetch), `analysis/portfolio.py` (valuation) and `admin_engine` keep the full
historical `tickers`.

### 2.3 Known caveat

`get_open_tickers` needs the `stock_splits` column from price data, so it can only be
used where prices are loaded (the app layer), not at pure config-load time.

### 2.4 Effort & risks

- **Effort: small (~1 h incl. tests).**
- Tests: buy-then-full-sell excluded; partial sell kept; buy-sell-rebuy kept;
  transaction-only ticker kept; non-transactional types unchanged; float epsilon.
- Risk: none for valuation/ETL since those paths keep using `tickers`; only UI lists
  change.

---

## 3. Open questions for review

1. Duplicate portfolio names across files in `config/portfolios/`: skip-with-error-log
   (consistent with `UserPortfolioManager`) or hard fail at load time?
2. Legacy `config/portfolios.yaml`: load as fallback automatically, or require manual
   move into `config/portfolios/` (cleaner, one-time migration)?
3. File shape inside the directory: require the `portfolios:` root key in every file
   (consistent with today), or also allow a bare `name: {...}` mapping per file?
4. Resolved: `01_Overview.py` keeps the full historical tickers (performance/PnL);
   asset detail / screener / LLM context use open tickers for selectable lists only.

## 4. Summary

| Item | Files | Effort | Main risk |
|---|---|---|---|
| Multi-file portfolio dir | `settings.py` (+ optional `portfolio_loader.py`), example file, tests, docs | ~1–2 h | Duplicate-name policy; migration of existing file |
| Open tickers for sold-out positions | `analysis/portfolio.py` (`get_open_tickers`), `data_loader.py` (`portfolio_dict`), `02_Asset_Detail.py` (ticker options), tests | ~1 h | Needs `stock_splits` from price data, so only usable in the app layer |
