---
name: streamlit-mvc
description: Plan or implement Streamlit UI in src/app/ using the MVC split and depot-dashboard strategy, including surface-specific table column budgets; very simple pages may skip MVC as a single file.
---

# Streamlit MVC

The optional Streamlit UI skeleton lives in `src/app/`. Apply the MVC split when a page actually needs the separation. **Very simple pages can skip MVC** and be implemented in a single file (e.g., directly in the page script).

- **Pages (`src/app/pages/` + entry script `src/app/00_Startpage.py`):** Thin controllers / entrypoints. NO calculation logic — they wire logic to views and stay minimal.
- **Logic (`src/app/logic/`):** Pure-Python data fetching, caching, and processing. No `st.*` calls; returns clean Polars DataFrames or plain data.
- **Views (`src/app/views/`):** Pure UI rendering (Streamlit widgets, Plotly). Receives prepared data; NEVER reads files directly.

## Organization rule

- Simple feature → single file per layer (e.g., `logic/overview.py` + `views/overview.py`).
- Complex feature → subdirectory package with `__init__.py` (e.g., `logic/stock_detail/`).

## Project strategy & table density

Read `docs/knowledge/streamlit-strategy.md` before planning or changing non-trivial Streamlit behavior. It is the source of truth for caching, session state, visual conventions, financial-domain invariants, and verification.

When planning or changing tables, specify the exact transmitted column budget up front:

- Startpage watchlist ("quick pulse"): 7 columns.
- Stock screener ("active comparison"): 9–10 columns.

Subset DataFrames to visible columns before passing a Pandas `Styler` to `st.dataframe()`; `column_order` alone still transmits hidden columns. Place provenance, anchors, diagnostics, and details in `@st.fragment` progressive disclosure instead of widening overview tables.
