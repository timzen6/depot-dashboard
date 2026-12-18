---
name: streamlit-mvc
description: Apply the Streamlit MVC pattern when working in src/app/ — thin pages, pure logic/ without st.* calls, views/ rendering prepared data only; very simple pages may skip MVC as a single file.
---

# Streamlit MVC

The optional Streamlit UI skeleton lives in `src/app/`. Apply the MVC split when a page actually needs the separation. **Very simple pages can skip MVC** and be implemented in a single file (e.g., directly in the page script).

- **Pages (`src/app/pages/` + entry script `src/app/00_Startpage.py`):** Thin controllers / entrypoints. NO calculation logic — they wire logic to views and stay minimal.
- **Logic (`src/app/logic/`):** Pure-Python data fetching, caching, and processing. No `st.*` calls; returns clean Polars DataFrames or plain data.
- **Views (`src/app/views/`):** Pure UI rendering (Streamlit widgets, Plotly). Receives prepared data; NEVER reads files directly.

## Organization rule

- Simple feature → single file per layer (e.g., `logic/overview.py` + `views/overview.py`).
- Complex feature → subdirectory package with `__init__.py` (e.g., `logic/stock_detail/`).
