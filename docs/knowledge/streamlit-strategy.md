# Streamlit Application Strategy

Architectural rules and UI conventions for this personal financial dashboard (`uv`, `justfile`, Polars, Streamlit 1.62+). Prioritize clarity, domain accuracy, and visual character over generic enterprise boilerplate.

---

## 1. Project Identity & Anti-Sterility Rule

> **Core Principle:** This is a **personal hobby and research project**, not a corporate B2B SaaS product. Visual character and scannability take precedence over sterile enterprise minimalism.

- **Preserve visual character:** Expressive category emojis (e.g., `💰` valuation, `💎` quality, `🏰` balance sheet, `⏱️` timing), company icons, country flags, and playful visual anchors are deliberate design features that aid fast scanning and make the tool enjoyable to use.
- **Do not "corporatize" the UI:** When refactoring or unifying views, do **not** strip emojis, flatten nuanced color scales, or remove domain columns unless explicitly asked.
- **Earn compactness cleanly:** Achieve compact layouts through concise header labels and progressive disclosure rather than grey, lifeless text tables.

---

## 2. Layering (`pages/` -> `logic/` -> `views/`)

Separate concerns when a page has non-trivial calculations or state; keep trivial views simple without forcing empty wrapper files.

```text
src/app/
├── 00_Startpage.py  # Landing page entry point (launch via `uv run just app`)
├── pages/           # Controllers (01_Overview.py, 03_Stock_Screener.py, ...) — wiring & flow control
├── logic/           # Pure Polars/Python domain & display projections (no Streamlit widget calls)
└── views/           # `render_*()` functions, Plotly figures, Pandas Styler, widget bindings
```

### Pages (Controllers)
- **Wiring & flow control:** Call `st.set_page_config()`, read top-level inputs, invoke `logic/`, and pass results to `views/`. Use `st.stop()` for early returns on empty selections.
- **Error transparency:** Avoid wrapping whole pages in broad `try/except Exception` blocks—let unexpected tracebacks surface during development and handle empty states locally per chart or table.

### Logic (Domain & Projections)
- **Pure functions:** Write browser-independent Polars/Python functions taking DataFrames or configs and returning typed dataclasses or DataFrames.
- **Explicit boundaries:** Keep file I/O, external APIs, and `@st.cache_*` decorators isolated at loader boundaries (`data_loader.py`).

### Views (Rendering)
- **Presentation only:** Handle formatting, badges, Pandas `Styler` rules, and subsetting visible columns (`df.loc[:, visible_columns].style`).
- **No domain math:** Avoid recomputing domain metrics or FX conversions inside view functions.

---

## 3. Caching & Data Containers

Cache at composition and I/O boundaries while keeping pure calculation functions undecorated.

```python
@dataclass
class DashboardData:
    prices: pl.DataFrame
    fundamentals: pl.DataFrame
    metadata: pl.DataFrame
    valuation_baselines: pl.DataFrame
    load_id: str  # New UUID on every data/config reload
```

- **Generation-keyed snapshots:** Prefix large containers with an underscore (`_data: DashboardData`) so Streamlit skips expensive DataFrame hashing, and key `@st.cache_data(max_entries=4, show_spinner=False)` on `load_id`.
- **Freshness contract:** Use `load_id` caching only when `load_id` is replaced on every underlying data or YAML config refresh; do not rely on TTLs to fix logical staleness.
- **Polars execution:** Prefer eager Polars DataFrames for readability; reach for `LazyFrame` / `scan_parquet` at I/O boundaries or measured bottlenecks.

---

## 4. Session State, Fragments & Stable Selection

### Session State & Canonical IDs
- **Intentional state:** Reserve `st.session_state` for filter resets (`Clear Filters` callbacks) and canonical entity selection rather than caching computed DataFrames.
- **Canonical IDs over row indices:** DataFrame row positions break across sorting, filtering, and re-runs. Persist canonical ticker symbols via `prepare_ticker_selection()` and `key_to_selected_tickers()` in `src/app/views/tables.py`.
- **Revision-bound callbacks:** Track a render revision whenever the visible ordered ticker tuple changes, bind `on_select` callbacks to the emitting revision so stale events cannot pick the wrong stock, and intersect saved tickers against the visible universe.

### Fragments (`@st.fragment()`)
- **Boundary placement:** Load cached data and shared snapshots *above* the fragment; keep interactive table selection and progressive detail rendering *inside* it so row clicks do not re-run the full page.
- **Namespaced keys:** Use feature-prefixed widget keys so pages sharing a selector helper (Entry, LLM Context, Reverse DCF) do not collide.

---

## 5. Visual System & Surface-Specific Density

Reference named palette constants from `src/app/views/colors.py` and shared mappings from `src/app/views/constants.py` (use amber/gold instead of pure `#FFFF00` yellow on white backgrounds). See [Streamlit Visual Patterns](streamlit-visual-patterns.md) for progressive-disclosure mechanics.

### Surface-Specific Color Depth
- **Startpage Watchlist ("Calm" quick pulse):** 7 compact transmitted columns with click-to-reveal `@st.fragment` details. Uses active anchors (curated override when valid, else model `P20`/`P50`) with an `elevated` tolerance band (`(P50, P65]` or up to `1.15x` beyond curated `Fair`, mirrored for FCF yield). Only extremes fill with color (green = `good`, red = `outside`; `fair`, `elevated`, and `neutral` stay uncolored, with exact status and `Fair`-implied EUR anchor prices shown in details).
- **Stock Screener ("Nuanced" active comparison):** Richer 10-column overview (`Name`/info, strict `EUR Price`, `P/E`, `Med P/E`, `Fwd P/E`, `FCF %`, `ROCE`, `EBIT %`, `5Y Avg Growth`, and `Valuation Class`) using a purely empirical **5-level model-quantile color scale** (`<= P20` strong green, `(P20, P35]` soft green, `(P35, P65]` uncolored neutral corridor, `(P65, P80]` amber, `> P80` red; mirrored for FCF yield) so cross-sectional comparisons share a uniform statistical yardstick. Selected financial details progressively disclose `Tactical Class`, numeric compact EUR market cap, `Revenue Growth (YoY)`, payout, cash conversion, leverage, and the 30-day price sparkline.
- **No forced uniformity:** Keep surface-specific column budgets and color depth decoupled via view-level mapping helpers rather than forcing one 2-color or 5-color policy across all tables.

### Hygiene & Charting
- **Honest neutral states:** Leave cells uncolored whenever a metric is `neutral`, stale, ineligible, tied, or backed by an unreliable baseline. Pair colors and icon badges with `help` tooltips or an expander legend.
- **Payload hygiene:** Subset DataFrames to visible columns *before* passing a Pandas `Styler` to `st.dataframe()`, because `column_order` alone still transmits hidden columns to the browser's column menu.
- **Plotly defaults:** Use `template="plotly_white"`, consistent heights, and avoid repeating the chart title on the y-axis.

---

## 6. Domain Invariants (Financial Data)

- **Strict EUR display vs. local timing:** Convert monetary display columns via `FXEngine(..., strict=True)`. Missing, stale (> 7 calendar days), or unsupported currencies yield `null` plus an explicit reason—never a silent native-currency fallback. Show FX reason columns only when at least one visible row has a non-null reason. Keep unitless ratios unconverted and compute technical timing (`SMA200`, `50d Z-score`, limit discounts) on **local split-adjusted prices**.
- **Model baselines vs. curated overrides:** Shared historical quantiles (`P20..P80`) come from monthly last-valid snapshots in `valuation_baseline.py`. Curated YAML overrides (`config/landing_page.yaml`) can supply active `Good/Fair` anchors on watchlists through their `expiry_date`, while descriptive `model_p50` medians in Reverse DCF, Asset Detail reference lines, and LLM exports remain strictly model-only.
- **Unavailable vs. healthy:** Financial ratios with invalid denominators (such as `Payout / FCF` when `FCF <= 0`, or `Net Debt / EBIT` when `EBIT <= 0`) resolve to `null`/blank rather than carrying forward a prior healthy year or displaying a misleading negative ratio.
- **Reverse DCF growth defaults:** The shared 5Y/10Y projected-growth sliders start from finite `revenue_growth_5y_avg` (contiguous 3–5Y geometric CAGR), falling back to single-year `revenue_growth` when the multi-year metric is unavailable. Negative or missing active anchors clamp to `0.0`, and existing upper slider bounds still apply.

---

## 7. Verification Standards

Run `uv run just verify` (Ruff lint/format, `mypy --strict src`, and `pytest`). Cover three layers when changing UI or data contracts:

1. **Logic (`pytest`):** Pure calculations, strict FX boundaries, staleness and reliability gates, and null or non-finite edge cases.
2. **Views (`pytest`):** Transmitted `Styler.data.columns`, conditional FX-reason column visibility, applied HTML background colors, and neutral uncolored fallbacks.
3. **Pages (`streamlit.testing.v1.AppTest`):** Smoke-test page renders and simulate `WidgetStates` row-selection events across filter changes, same-count reorders, and currency toggles.
