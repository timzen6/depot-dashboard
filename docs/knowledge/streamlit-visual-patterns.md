# Streamlit Visual Patterns

Lessons from the Startpage overhaul. These patterns are candidates for the project template;
the concrete financial mappings remain in this repository.

## Compact tables use progressive disclosure

- Start with one row per entity and roughly 5–9 visible columns. The first Startpage rewrite
  rendered 16–17 columns and made the page horizontally unusable.
- Show **one identity field**—company name or ticker, not both. Keep the canonical ticker in
  the underlying data for selection and details.
- Use narrow icon columns for company, country/sector, and row details. Give icon headers
  accessible `help` text; never communicate essential information by icon alone.
- Move thresholds, sources, diagnostics, and historical evidence into selected-row details.
  A narrow final details column plus `selection_mode="single-row"` is preferable to permanently
  rendering every diagnostic field. Leave the cell blank when there is no warning and use `⚠️`
  only for severe diagnostics; routine informational notes stay in details as plain captions and
  do not trigger warning icons or warning boxes.
- Pass only the visible columns to `st.dataframe()`. `column_order` alone leaves omitted
  fields available in Streamlit's column-visibility menu. Style from the full server-side
  frame, then subset the Styler before rendering.
- Run an interactive table in `@st.fragment()` when a row click should not reload the full
  data pipeline. Track ordered canonical row identities and clear positional selection when
  that list changes, including same-count reorders; also discard out-of-bounds stale indices.

The reusable implementation lives in `src/app/views/tables.py`; company/country/sector emoji
mappings live in `src/app/views/constants.py`.

## Color is semantic, not decorative

- Reserve green for `good` and red for `outside` in the valuation watchlist.
- `fair` and `neutral` deliberately have no fill. Do not use blue for an ordinary state.
- Do not render a duplicate status column when color provides the summary. Because Fair and
  Neutral are intentionally both quiet, the selected-row details must still state the exact
  status and diagnostic reason.
- Style only the metric cells, not entire rows. This preserves scanning and avoids a wall of
  color.

## Valuation details show implied EUR prices

- Keep ratio anchors out of the main table, but show their implied EUR prices beside them in
  selected-row details: P/E price = current EUR price × anchor P/E ÷ current P/E; FCF price =
  current EUR price × current FCF yield ÷ anchor FCF yield.
- These formulas use the current EUR price and current fundamentals consistently. Neutral,
  non-positive, non-finite, or otherwise invalid inputs produce `—`, not a misleading price.
- `annual_fcf_fallback` and `mixed_fcf_source_history` are informational in this dashboard:
  retain their notes for transparency without treating them as severe warnings.

## Responsive layout follows reading order

- Give primary sections the full content width instead of squeezing them into a narrow side
  column.
- Keep DOM order identical on desktop and mobile: **Overview → Reports → Watchlist**.
- Use plain `st.columns(2)` for the two report tables to stay within the declared Streamlit
  dependency range. They are side by side on wide screens and stack in the same order on
  narrow screens. Give long report tables a fixed pixel `height` (240px here) so they scroll
  vertically instead of pushing the rest of the page down; keep their width responsive.
- Avoid empty headers or spacers used only to force alignment.
- Check the introduction version of every new Streamlit API against `pyproject.toml`.
  This repo declares **1.62+**; update the dependency floor and `uv.lock` together rather
  than allowing an older installation to fail at runtime.

## Provider names are normalized at both boundaries

German-language provider data can contain names such as
`Brenntag SE                   N`, where `N` denotes Namensaktien. The suffix creates a
misleadingly wide name column.

`src/core/company_names.py` trims outer whitespace, then removes standalone `N` and legacy `I`
suffixes only when preceded by at least two whitespace characters. Apply it during Pydantic
metadata validation and when reading existing Parquet metadata; fixing only new ingestion
leaves current data broken.

## Template checklist

1. Prepare display-ready data in `logic/`; keep Streamlit rendering in `views/`.
2. Count visible columns before adding another field; prefer details on demand.
3. Reuse semantic table styling and icon mappings instead of page-specific copies.
4. Test the transmitted schema, applied styles, selected-row details, identity changes,
   schema-less empty inputs, and narrow-screen order—not just `column_order`.
5. Normalize unstable external display strings, including trailing whitespace, at ingestion
   and the existing-data boundary.
