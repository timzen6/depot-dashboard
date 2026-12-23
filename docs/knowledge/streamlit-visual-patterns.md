# Streamlit Visual Patterns

Reusable guidance for designing dense but readable Streamlit tables and dashboards. The goal is
not to show every available field. It is to make the important comparison visible immediately and
keep supporting evidence one interaction away.

## Start with the question the table answers

Choose the default columns from the user's task, not from the data schema:

- **Compare:** show the identity and the few metrics needed to rank or contrast rows.
- **Monitor:** show current state, exceptional values, and a clear way to investigate problems.
- **Investigate:** use the main table to find a row, then reveal evidence in a detail view.

Every visible column should earn its place. If a field is mainly useful for troubleshooting,
validation, or one occasional workflow, move it to optional details rather than giving it permanent
space.

| Surface | Good contents | Usually keep out |
| --- | --- | --- |
| Main table | One identity field, key current metrics, meaningful status, detail affordance | Long descriptions, source metadata, thresholds, history, raw diagnostics |
| Selected-row details | Exact values and status reasons, supporting metrics, sources, dates, diagnostics | An unfiltered copy of the whole dataset |
| Drill-down view | Large histories, charts, raw records, and other high-volume evidence | Information needed for the default comparison |

A good default table answers its primary question without requiring a click. Details add depth
without removing the user's context.

## Use progressive disclosure

- Keep one row per entity and retain a stable canonical identifier in the underlying data, even when
  it is not displayed.
- Show one identity field where possible. Avoid repeating the same entity as both a long name and an
  identifier unless users genuinely need both for the task.
- Use concise headers, put units or currency in the header, and move long labels and explanations
  into column `help` text or details.
- Combine related metadata into a compact column only when the result remains understandable. Narrow
  icon columns can save space, but essential information must also be available as text, in `help`,
  or in details.
- Offer details through a selected-row panel, expander, tabs, popover, or drill-down page. Prefer a
  narrow details affordance and single-row selection for entity tables over permanently rendering
  every diagnostic field.
- Do not hide information required for the default task inside an optional view. Progressive
  disclosure should remove secondary density, not make the main table ambiguous.
- Leave an indicator cell blank when there is nothing exceptional to report. Reserve warning icons
  and warning boxes for severe or actionable conditions; routine notes belong in details as plain
  captions.

There is no universal column quota. Use compact identity and metadata columns, concise headers, and
deliberate widths to fit the decision-critical fields. Add a field only when it improves scanning;
if the table needs horizontal scrolling at the target viewport, move secondary fields to details or
split the content into purposeful views.

## Make dense tables scannable

- Keep column order and terminology consistent across related tables.
- Align numeric columns consistently and hide the index unless it has meaning for the user.
- Give identity and long-text columns enough width; keep genuinely narrow metrics narrow. Do not use
  empty headers or spacer columns merely to force alignment.
- Use `height="content"` for short tables. For long tables, use a deliberate fixed height so they
  scroll vertically instead of pushing the rest of the page down; keep their width responsive.
- Design for the intended viewport and check narrow screens. Primary content should generally use
  the full content width, and DOM order should remain the same when columns stack on mobile.
- Provide useful empty states. Show missing or invalid values as `—` (or another explicit missing
  marker), never as a misleading zero.

## Round numbers for reading, not for calculation

- Keep full-precision values in the data and use them for calculations, thresholds, and status
  decisions. Round only at the presentation boundary.
- Use one deliberate precision per metric and keep it consistent across comparable tables. Counts
  usually need no decimals; percentages, ratios, and prices need only enough decimals to support the
  decision. More decimals are not automatically more informative.
- Use `st.column_config.NumberColumn` formats (or prepare display strings in `logic/`) for consistent
  decimal places and suffixes. Use thousands separators for large values, and make clear whether a
  percentage value is stored as a fraction or as percentage points before applying a `%` format.
- Put currency and units in the column label instead of repeating them in every cell. Use compact
  notation such as thousands or millions only when the unit is explicit and the exact value remains
  available in details.
- Do not mix units or currencies in one column without making the conversion explicit. Use a
  consistent date format as well.
- Check that rounding does not make distinct values look identical or change an apparent status.
  When precision matters, reveal the less-rounded value in details.

## Use color semantically and accessibly

- Define the palette and semantic mappings once and reuse them. Typical meanings are green for a
  favorable state, red for an adverse or critical state, amber for attention, and gray/no fill for a
  neutral state. Blue is useful for primary or categorical emphasis, not as an arbitrary extra status.
- Define what “good” and “bad” mean in domain logic. The direction depends on the metric: a higher
  value is not universally better.
- Choose the scale to match the data: a diverging scale for good/neutral/bad with a meaningful
  midpoint, a sequential scale for magnitude, and a categorical scale for unordered categories.
- Never make color the only encoding. Pair it with text, an icon, accessible `help`, or exact status
  and reasons in details, and check contrast and color-vision accessibility.
- Style the cells that carry the meaning rather than coloring entire rows. A few targeted highlights
  are easier to scan than a wall of color.
- Avoid decorative rainbow coloring and pure yellow on light backgrounds. Use restrained fills with
  readable text, and keep the same color meaning across pages.
- Avoid a duplicate status column when it merely repeats the color summary, but keep the exact status
  available in text or details so quiet/neutral states remain distinguishable.

## Make tables lively without making them noisy

“Lively” should come from clear hierarchy and purposeful cues, not decoration:

- Use a small number of recognizable icons for identity or category when they genuinely save space.
  Centralize icon mappings and give icon headers accessible `help` text.
- Add sparklines, data bars, or trend indicators only when they reveal a trend or magnitude that the
  numeric columns do not. Label their meaning and provide the underlying values in details.
- Use semantic highlights for exceptions and a clear selected-row treatment for investigation.
- Prefer one strong visual signal per concept. Emoji on every cell, animated decoration, and many
  competing colors make dense data harder to read.
- Keep typography, spacing, headers, and empty states consistent so the table feels polished rather
  than busy.

## Keep interaction and rendering robust

- Prepare display-ready data in `logic/`; keep Streamlit rendering in `views/`. Reuse shared table
  styling and icon helpers instead of copying page-specific implementations.
- Pass only the intended visible columns to `st.dataframe()`. `column_order` alone leaves omitted
  fields available in Streamlit's column-visibility menu. When hidden fields are needed for styling
  or details, keep them server-side and subset the Styler/data before rendering.
- Put an interactive table in `@st.fragment()` when a row click should not rerun an expensive data
  pipeline. Track ordered canonical row identities and clear positional selection when that list
  changes, including same-count reorders; discard out-of-bounds stale indices.
- Check the introduction version of every Streamlit API against `pyproject.toml`. Update the
  dependency floor and `uv.lock` together when a newer API is required.
- Normalize unstable external display strings, including surrounding whitespace, at ingestion and
  when reading existing data. Fixing only new ingestion leaves current data visually broken.

## Checklist

1. Write down the question the default table must answer.
2. Give every visible column a job; move supporting evidence to optional details.
3. Keep a stable row identity and avoid duplicate identity fields.
4. Use concise labels, deliberate widths, consistent number formats, and presentation-only rounding.
5. Apply semantic, accessible color to the relevant cells—not the whole row.
6. Use icons and visual cues sparingly, with text or details available as a fallback.
7. Test realistic long values, missing data, empty inputs, selection changes, and narrow screens.
8. Verify the transmitted schema and styles, not just `column_order`, and check Streamlit API
   compatibility.
