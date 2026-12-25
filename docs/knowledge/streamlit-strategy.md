# Streamlit Application Strategy

Learnings and patterns from building a Streamlit-based financial dashboard. These are heuristics from one project, not universal laws: apply them when they solve a current problem, and remove abstractions that no longer earn their complexity. Part 2 contains domain examples, not required architecture.

---

## Part 1: General Blueprint

### 1. The Core Problem with Streamlit

Streamlit re-runs scripts top-to-bottom on every interaction. Without structure, this can lead to:
- Spaghetti code mixing data loading, computation, and UI in one file.
- Redundant recomputation killing responsiveness.
- Unmaintainable pages that grow until their behavior is difficult to reason about.

The patterns below are options for **taming the re-run model**, not a mandatory framework.

---

### 2. MVC Layering — A Scaling Tool, Not a Dogma

Separate concerns when that improves testing or navigation. Very simple pages may keep their wiring and rendering in one file; do not create three modules for a static table.

```
src/app/
├── pages/     # Controller — wiring only
├── logic/     # Model — data preparation and domain logic
└── views/     # View — rendering and presentation-only preparation
```

#### Pages (Controller)
- Keep controllers thin: `set_page_config`, widgets, logic calls, and passing prepared results to views.
- Treat growing line count as a smell to investigate, not a hard quota.
- Use `st.stop()` as early returns when data is missing or selections are invalid.

```python
# pages/01_overview.py — ideal shape
st.set_page_config(page_title="Overview", layout="wide")

data = load_data()
if not data:
    render_empty_state("No data available")
    st.stop()

selection = st.sidebar.selectbox("Pick one", options)
result = compute_something(data, selection)  # logic call
render_result_chart(result)  # view call
```

#### Logic (Model)
- Keep domain calculations pure Python/Polars, without widget calls, so they can be tested without a browser.
- Put file, API, and cache adapters at explicit application boundaries rather than spreading Streamlit calls through calculations.
- Take DataFrames or domain objects as input and return DataFrames, dataclasses, or other typed results.

#### Views (Rendering)
- Do not read files, call APIs, or repeat domain calculations.
- Presentation-only work is legitimate: display badges, cell styling, labels, formatting, and subsetting visible columns.
- Functions named `render_*()` receive prepared data; Plotly and Streamlit widget calls live here.

**Why this matters:** Clear boundaries localize changes and make behavior easier to test. They do not eliminate cross-layer schema contracts or guarantee that a renderer swap touches only one file.

---

### 3. The Complexity Scaler

Scale the structure to the concerns present, not to an arbitrary line or tab count:

| Complexity | Possible structure |
|---|---|
| **Trivial** (static text, one simple table) | Keep it in the page; add modules only if reuse or testing needs appear. |
| **Simple interactive feature** | Single `logic/feature.py` and `views/feature.py` when separation is useful. |
| **Several distinct concerns** | Split into focused modules; introduce packages only when navigation benefits. |

For packages, use `__init__.py` to expose a clean public API. Internal modules stay private. Prefer reusing or simplifying an existing path over adding wrappers and parallel abstractions.

---

### 4. Caching Strategy

Caching can improve responsiveness, but an incorrect freshness contract is worse than no cache.

#### Rules
1. **Cache at composition and I/O boundaries.** Keep pure domain calculations undecorated. A derived snapshot may also be cached when several pages, fragments, or filters reuse it and the avoided work justifies the cache contract.
2. Use `@st.cache_data` for serializable data and `@st.cache_resource` for connections, engines, or other shared resources. TTL is optional; explicit refresh or generation-based invalidation is often clearer.
3. Module-level functions keep cache contracts easy to inspect. Make freshness explicit instead of relying accidentally on object identity or mutable contents.

```python
@st.cache_data(max_entries=4, show_spinner=False)
def load_snapshot(load_id: str, _data: DashboardData) -> pl.DataFrame:
    """The caller must change load_id for every relevant data/config refresh."""
    return prepare_snapshot(_data)
```

Streamlit does not hash underscore-prefixed arguments such as `_data`; here, `load_id` is the cache identity. This pattern is safe only when the loader reliably replaces that ID whenever **any** input or configuration affecting the result changes. Otherwise, prefer normal argument hashing or another explicit invalidation strategy.

#### Anti-Patterns
- Skipping argument hashes without a reliable generation key, or changing the key for unrelated reasons.
- Assuming a TTL repairs logical staleness; it only expires entries by time.
- Caching every function by default. Compare hashing/serialization cost with recomputation and measure actual rerun behavior.
- Caching mutable state whose freshness cannot be explained in one sentence.

#### Lazy vs. Eager Polars
Prefer eager DataFrames for readability. Use `LazyFrame` for operations such as `scan_parquet` or heavy aggregations, or when measurement shows a real bottleneck—not as a default optimization.

---

### 5. Data Container Pattern

Bundle inputs when they share a loader or freshness lifecycle; do not create a container merely to satisfy an arbitrary argument-count rule:

```python
@dataclass
class DashboardData:
    prices: pl.DataFrame
    fundamentals: pl.DataFrame
    metadata: pl.DataFrame
    valuation_baselines: pl.DataFrame
    load_id: str
```

Benefits:
- One typed loader result keeps related inputs and their generation identity together.
- Cache wrappers can accept the container as an unhashed argument while keying freshness explicitly.
- Domain functions can still receive only the fields they need.

A container does not automatically preserve compatibility when extended; change its contract deliberately.

---

### 6. Session State Discipline

Session state is Streamlit's mutable escape hatch. Use it deliberately:

| Good Use | Bad Use |
|---|---|
| Persisting user filter selections across re-runs | Storing computed DataFrames instead of using a deliberate cache |
| "Reset filters" callback via `st.session_state.update(...)` | Complex state machines with many interdependent keys |
| Canonical ticker IDs for selections that must survive filtering or reordering | Duplicating widget state when its return value is sufficient |

**Clear Filters pattern:**
```python
def clear_filters():
    st.session_state["sector_filter"] = []
    st.session_state["portfolio_filter"] = []


st.sidebar.button("Clear Filters", on_click=clear_filters, type="primary")
```

**Positional tables need special care.** A row index is not a stable entity identity across sorting, filtering, or re-runs. When selection must survive those changes, persist canonical IDs such as tickers, map each event against the row order that emitted it, discard stale or out-of-bounds events, and reconcile saved IDs with the visible rows. A render revision or row-mapping key prevents an old event from selecting a different entity. Simple widgets usually need none of this machinery.

---

### 7. Fragment Pattern for Performance

`@st.fragment()` lets interactions inside a section re-run that section without re-running the entire script. Use it selectively for a measured, relatively independent expensive section—not as the default wrapper for every table.

```python
data = load_cached_data()
filters = sidebar_widgets()
prepared = prepare_dashboard(data, filters)


@st.fragment()
def render_dashboard(prepared):
    render_dashboard_tables(prepared)


render_dashboard(prepared)
```

Place expensive cached loading and shared preparation **above** the fragment, with rendering **inside** it. Full-page re-runs still execute top-level code; fragments neither replace caching nor repair stale selection identity.

Use stable, feature-prefixed widget keys, especially in reusable fragments. Positional selection widgets may also need a render revision whenever their row-to-entity mapping changes.

---

### 8. Visual Consistency System

Define visual constants once. Reference everywhere. For compact tables, semantic colors,
progressive row details, responsive reading order, and number formatting, see
[Streamlit Visual Patterns](streamlit-visual-patterns.md).

#### Color Palette
Create a `Colors` class or module with named constants:
```python
class Colors:
    blue = "#2563eb"
    green = "#059669"
    red = "#dc2626"
    amber = "#d97706"


COLOR_SCALE_GREEN_RED = [
    Colors.green,
    Colors.light_green,
    Colors.yellow,
    Colors.light_red,
    Colors.red,
]
COLOR_SCALE_CONTRAST = [Colors.blue, Colors.orange, Colors.teal, Colors.purple, ...]
```

Reuse the palette, but choose the scale for each surface's question. A calm two-color scheme may suit actionable extremes; a five-level baseline-relative scale may suit nuanced comparison. Define metric direction and references in domain logic, and leave neutral, missing, stale, or unreliable values uncolored rather than implying a judgment. Do not change a shared styling helper in a way that silently recolors every consumer.

Pair color with text, `help`, or details and explain the scale in a legend. Categorical scales (`CONTRAST`) are for unordered categories, not additional status levels.

**Lesson learned:** Pure yellow (`#FF0`) is invisible on white backgrounds. Use amber/gold instead.

#### Plotly Defaults
Standardize chart appearance:
- `template="plotly_white"` as the base.
- Remove redundant axis titles — if the chart title says "Revenue Growth", the y-axis doesn't need to repeat it.
- Consistent `height`, `margin`, and `legend` positioning.

#### Mapping Constants
Centralize repeated emoji/icon mappings (sector → emoji, country → flag) when they have several consumers. Keep icons consistent for categories within a surface, but do not force one global emoji ontology onto unrelated concepts. Always provide text, `help`, or a legend so the icon is not the only encoding.

---

### 9. Shared Components

Extract a shared component when multiple real callers need the same stable behavior, not preemptively for every repeated widget. Candidates include:

- **KPI cards** — `render_kpi_cards(metrics)` using `st.columns` + `st.metric`.
- **Empty states** — `render_empty_state(message, icon)` with a consistent look.
- **Selection helpers** — portfolio/ticker selectors with explicitly defined identity and event semantics.

Avoid a `common.py` dumping ground. Split by responsibility rather than a line quota, and do not let a shared style or selection helper impose one page's policy on every consumer.

---

### 10. Error Handling — Keep It Simple

For local/private-use dashboards, let errors propagate naturally. Wrapping everything in broad `try/except` blocks adds unnecessary layers and hides the actual problem.

**Preferred approach:**
- Handle errors **locally** where it matters: if data for a specific chart is missing, skip that chart or show an empty state — don't crash the whole page.
- Let unexpected errors bubble up with a full traceback. During development, a visible traceback is more useful than a generic `st.error()` message.
- Use `st.stop()` for early exits when a required selection is missing (not as error handling, but as flow control).
- Use `loguru` for structured logging when debugging is needed.

```python
# Flow control — not error handling
if selected_portfolio is None:
    render_empty_state("Select a portfolio to continue")
    st.stop()

# Local graceful degradation
if df_chart_data.is_empty():
    st.info("No data available for this selection.")
else:
    render_chart(df_chart_data)
```

**Anti-pattern:** A big `try/except Exception` around the entire page that swallows all errors into `st.error()`. This makes debugging harder, not easier.

---

### 11. Project Configuration

#### Config File Strategy
- Use YAML for user-facing configuration (portfolios, watchlists, tickers).
- Validate with **Pydantic models** on load — fail fast with clear error messages.
- Use `pathlib.Path` throughout. Never `os.path.join`.

#### Entry Point
```bash
streamlit run src/app/main.py
```
Use a `Makefile` or similar for the launch command so nobody needs to remember the path.

---

### 12. File I/O Hygiene

For apps that write data (ETL pipelines, user exports):
- **Atomic writes**: Write to `.tmp`, then rename. Prevents corruption on crash.
- **Parquet for analytical data**: Type-safe, compact, and readable with Polars `scan_parquet`; choose formats around actual consumers.
- Separate batch **data production** from interactive **data consumption** where possible. If the app must call an external API, isolate it at an I/O boundary, validate the response, and cache deliberately rather than repeating unstable calls on every widget re-run.

---

### 13. Multi-Page App Structure

Streamlit's built-in multi-page system uses filename prefixes for ordering:

```
pages/
├── 01_Overview.py
├── 02_Asset_Detail.py
├── 03_Stock_Screener.py
└── 09_Admin.py
```

- Number prefixes control sidebar order.
- Each page calls `st.set_page_config()` at the top.
- Skip numbers (01, 02, 03, 09) to leave room for insertion.
- A `00_Startpage.py` or `main.py` serves as the landing page.

---

### 14. Testing Approach

Test behavior that can regress, not every pixel. Pure domain logic is easiest to test, but Streamlit-specific state and rendering contracts also deserve targeted coverage when they matter.

- **Logic/domain:** Use standard pytest for calculations, validation, FX behavior, reliability gates, and empty or invalid inputs.
- **Views:** Capture column configurations and Styler HTML where useful. Verify visible schemas, conditional columns, labels, styles, and neutral states without requiring a browser for every formatting branch.
- **Pages/interactions:** Use `AppTest` smoke tests and focused integration tests for re-run-sensitive behavior: selection across filters and same-count reorders, stale events, cache reuse and refresh, strict FX gaps, and empty data.
- **Visual QA:** Still check layout, contrast, and dense real-world content, but do not use it as a substitute for interaction tests.

Add coverage when a behavior is risky now; deferring all UI tests until "later" often means they never happen.

---

## Part 2: Domain Examples (Financial Dashboard)

These choices came from a particular financial dashboard. Revalidate them against the source contracts, data grain, and user task instead of copying them into another app by default.

### Data Model Choices
- **Choose the fundamental shape around its use.** Long format (`[date, metric, value, period]`) can simplify metric-wise aggregation; validated wide reports can preserve source schemas and make report-period ratio inputs explicit. Do not reshape solely to follow a pattern.
- **Separate price and fundamental stores** when their refresh rates or schemas benefit from isolation. Partition by ticker only when query patterns justify it.
- **Derive shared metrics outside views**, at an ingestion or composition boundary. Validate unstable external inputs there and keep the calculations pure and reusable; avoid duplicating them independently in each page.

### Financial UI Patterns
- **Strategy Factor Profiles**: Grouped bars comparing a stock's factor scores with sector references can provide context when that comparison answers a real user question.
- **Conditional table styling**: A useful option when a reliable reference exists. Define direction and eligibility per metric, choose the number of levels per surface, and keep neutral or unreliable data uncolored.
- **Sparkline columns**: Useful for trend context in either a comparison table or selected-row details. Progressive disclosure may be better when the primary table is already dense.
- **Portfolio composition**: Sunbursts are one option for hierarchical breakdowns (Asset Class → Factor → Position), not a default chart for every portfolio.

### FX Handling
- A dedicated `FXEngine` can convert displayed monetary values using rates from the local data lake. Convert only monetary fields whose display currency changes. Keep unitless ratios unconverted, ensure their inputs are currency-consistent, and calculate local-price timing on native series.
- Strict conversion should return a null value and a reason for missing, stale, or unsupported rates rather than silently falling back to a native amount. Retain native values for diagnostics where useful.
- Put conversion at a logic or I/O boundary, not in views. Do not convert every field indiscriminately—each field needs explicit currency semantics.

### Portfolio Abstraction
- Portfolio types (`absolute`, `transactional`, `watchlist`) can drive different calculation paths when those semantics are genuinely different.
- YAML and Pydantic can add instances of an existing type without code changes. A new type or calculation behavior still requires engine changes and tests.
