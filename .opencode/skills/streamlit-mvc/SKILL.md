---
name: streamlit-mvc
description: Apply depot-dashboard Streamlit MVC conventions when planning, implementing, reviewing, or shipping UI in src/app/ (including /ship), including column budgets, @st.fragment details, and the Pandas Styler view boundary; very simple pages may skip MVC.
---

# Streamlit MVC

The optional Streamlit UI skeleton lives in `src/app/`. Apply the MVC split when a page actually needs the separation. **Very simple pages can skip MVC** and be implemented in a single file (e.g., directly in the page script).

- **Pages (`src/app/pages/` + entry script `src/app/00_Startpage.py`):** Thin controllers / entrypoints. NO calculation logic — they wire logic to views and stay minimal.
- **Logic (`src/app/logic/`):** Fetches and processes data, returning Polars DataFrames or plain data. No Streamlit rendering calls (`st.write`, `st.metric`, etc.). Use `@st.cache_data` or `@st.cache_resource` only at the loader boundary; keep calculations undecorated.
- **Views (`src/app/views/`):** Pure UI rendering (Streamlit widgets, Plotly). Receives prepared data; NEVER reads files directly.

## Organization rule

- Simple feature → single file per layer (e.g., `logic/overview.py` + `views/overview.py`).
- Complex feature → subdirectory package with `__init__.py` (e.g., `logic/stock_detail/`).

## Project strategy, table density & view boundaries

Read `docs/knowledge/streamlit-strategy.md` before planning or changing non-trivial Streamlit behavior. It is the source of truth for caching, session state, visual conventions, financial-domain invariants, and verification.

When planning or changing tables, apply the surface budget and name the exact visible subset up front:

- Quick-pulse tables (for example, the Startpage watchlist): about 7 transmitted columns.
- Comparison tables (for example, the Stock Screener): 9–10 transmitted columns.

Place provenance, anchors, diagnostics, and details in `@st.fragment` progressive disclosure instead of widening overview tables.

Use Pandas `Styler` exclusively in `src/app/views/`, never in pages or `src/app/logic/`. Subset display-ready DataFrames to visible columns before converting or styling them for `st.dataframe()`; `column_order` alone still transmits hidden columns.
