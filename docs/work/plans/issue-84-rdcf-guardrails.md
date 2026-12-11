# Plan: Issue #84 — rDCF Tool Enhancement

> **Source:** GitHub #84 `[rDCF/UI] rDCF Tool Enhancement (Cash Conversion, Terminal PE Check & Value Distribution)`

## 1. Goal & Scope 🎯

Integrate three compact guardrails into the Reverse DCF tool (`src/app/pages/06_Reverse_DCF_Simulation.py` and `src/app/logic/dcf.py`) to prevent systematic overvaluation and silent assumption inconsistencies:

*   **A. Cash Conversion (`CC`), 2 Modes:** Support `cc_mode` (`"constant"` | `"linear"`) with inputs `constant_cc`, `projected_cc_5y`, and `projected_cc_10y`. Calculate `FCF_t = Net_Income_t * CC_t` for years 1–10 while keeping Terminal Value based on `Net_Income_10 * terminal_pe`.
*   **B. Terminal PE Plausibility Check (Reverse Gordon Growth):** Replace static growth corridors and sector-PE penalties with a dynamic traffic light driven by the **implied perpetual growth rate ($g_{\text{implied}}$)**, paired with the stock's own historical median PE as reference.
*   **C. Annual Value Distribution:** Visualize discounted FCFs (Years 1–10) vs. discounted Terminal Value (Bar 11) in an 11-bar chart alongside a calibrated `Terminal Value Share: XX%` badge.

**Out of scope:** Persisted scenario configs, changes to other pages.

---

## 2. Methodological & Architectural Decisions ⚖️

### Cash Conversion Modes
*   **`cc_mode = "constant"` (Default):** Single `constant_cc` applies to all years 1–10. UI slider defaults to `min(mean_cash_conversion_ratio, 1.0)`; current CC remains visible as a reference metric. Dataclass defaults (`"constant"`, `constant_cc = 1.0`) guarantee 100% backward compatibility for legacy JSON payloads. In constant mode, the INGR acceptance target is exact (`67.42 * 0.83 = 55.96`).
*   **`cc_mode = "linear"`:** Years 1–5 interpolate from `current_cc` to `projected_cc_5y`; Years 6–10 interpolate from `projected_cc_5y` to `projected_cc_10y` (mirrors existing `margin` projection).
*   **Safeguard:** Display a soft-cap warning whenever any CC input exceeds `1.05` (both modes).
*   **Sensitivity Matrix:** Numeric CC variables (`constant_cc`, `projected_cc_5y`, `projected_cc_10y`) are selectable as row/col/static variables; `cc_mode` is controlled only in the main input form.

### Terminal PE Check: Reverse Gordon Growth
*   **Equity Consistency:** Because Terminal Value is equity-based (`Net_Income_10 * terminal_pe`), the denominator uses the **Cost of Equity / Hurdle Rate** (`discount_rate`, $r$) rather than WACC.
*   **Exact Formulas:**
    *   Implied Perpetual Growth: `g_implied = (terminal_pe * r - cc_10) / (terminal_pe + cc_10)`
    *   Implied Terminal PE (Info Box, using `g = projected_growth_10y` if `g < r`): `pe_implied = (cc_10 * (1 + g)) / (r - g)`
    *   Edge cases (`r <= g` or `terminal_pe <= 0`): Handle gracefully with a dedicated warning, never crash.
*   **Dynamic Traffic Light (Quality-Calibrated):**
    *   🟢 **Green (`g_implied <= 3.5%`):** Conservative, aligned with long-term nominal GDP + pricing power.
    *   🟡 **Yellow (`3.5% < g_implied <= 5.0%`):** Quality buffer for wide-moat compounders with extended competitive advantage periods; requires conscious thesis justification.
    *   🔴 **Red (`g_implied > 5.0%` or hard cap `terminal_pe > 28`):** Assumes perpetual above-GDP growth beyond Year 10 or excessive exit-multiple optimism.
*   **Reference Metric:** Display the company's own **historical median PE** (`median_pe_ttm`) instead of `1.3 * sector_pe` to avoid systematic false alarms on structural Quality monopolies (e.g., Hermès, ASML, S&P Global).

### Terminal Value Share Thresholds
*   Calibrated for 10-year Quality compounder DCFs where back-loaded cash flows naturally push TV share into the 65–75% range:
    *   🟢 **Green:** `< 65%` (Robust)
    *   🟡 **Yellow:** `65–75%` (Elevated TV sensitivity)
    *   🔴 **Red:** `> 75%` (High TV dominance — stress test recommended)

---

## 3. Affected Files 🛠️

### `src/app/logic/dcf.py`
*   **`DCFInputs`:** Add `cc_mode: Literal["constant", "linear"] = "constant"`, `constant_cc: float = 1.0`, `projected_cc_5y: float = 1.0`, `projected_cc_10y: float = 1.0`.
*   **`_project_cashflows(data, inputs) -> pl.DataFrame`:** Refactor projection to yield `net_income`, `cc`, `fcf`, and `discounted_fcf`; branch `cc` column on `inputs.cc_mode`.
*   **`run_dcf_simulation()`:** Sum discounted **FCF** (replacing net income) + unchanged Terminal Value.
*   **`compute_value_distribution(data, inputs) -> pl.DataFrame`:** Return 11 rows (Years 1–10 discounted FCF per share + Year 10 discounted TV per share) and compute `tv_share`.
*   **`check_terminal_pe(terminal_pe, discount_rate, cc_10, growth_10y, median_pe_ttm) -> TerminalPECheck`:** Pure function returning status (`ok` / `warn` / `error`), `implied_g`, `implied_pe` (optional if `discount_rate <= growth_10y`), and human-readable messages.

### `src/app/pages/06_Reverse_DCF_Simulation.py`
*   **Input Form (`display_input_form`):** Add CC mode toggle (`st.segmented_control` / `st.radio`), conditional CC sliders (1 slider in constant mode, 2 in linear mode), and `st.warning` when any CC > 1.05.
*   **Terminal PE Guardrail:** Render traffic light + Reverse Gordon Growth info box (`g_implied`, `pe_implied`, and `median_pe_ttm` reference) directly next to the `terminal_pe` slider.
*   **Result View (`display_dcf_result`):** Render 11-bar Annual Value Distribution chart + color-coded `Terminal Value Share` badge.
*   **Sensitivity Matrix:** Extend `input_prettify_mapping`, `dcf_inputs`, and `get_default_input_value()` for the numeric CC variables.

### Tests & Documentation
*   **`tests/test_dcf.py` (new):** Unit tests covering all new logic and edge cases.
*   **`docs/adr/decisions.md` (optional):** Record ADR (*"TV stays NI-based; FCF discounted with CC; Reverse Gordon Growth uses Cost of Equity"*).

---

## 4. Implementation Steps & Checkpoints ✅

1.  **Core CC Logic (`dcf.py`):** Add `DCFInputs` defaults, implement `_project_cashflows` with both CC modes, update `run_dcf_simulation()`, and write CC tests (constant exact scaling, linear interpolation, backward compatibility).
    *   *Checkpoint 1:* `uv run pytest tests/test_dcf.py -q`
2.  **Plausibility & Distribution Logic (`dcf.py`):** Implement `check_terminal_pe()` (Reverse Gordon Growth + edge cases) and `compute_value_distribution()`, plus corresponding unit tests.
    *   *Checkpoint 2:* `uv run pytest tests/test_dcf.py -q`
3.  **UI & Sensitivity Integration (`06_Reverse_DCF_Simulation.py`):** Add CC toggle/sliders/warnings, Terminal PE traffic light + info box, 11-bar chart + TV-share badge, and sensitivity matrix support.
    *   *Checkpoint 3:* Manual UI verification (`just app` -> *Reverse DCF Simulation*).
4.  **Quality Gate:** Run `just check` (ruff, ruff-format, mypy) and optionally add the ADR entry.

---

## 5. Verification Plan 🧪

*   **Automated (`uv run pytest tests/test_dcf.py -q`):**
    *   Backward compatibility: Legacy inputs without CC fields yield identical results (`CC = 1.0` constant).
    *   Constant CC: Exact FCF-PV scaling (`* 0.83`) with Terminal Value unchanged.
    *   Linear CC: Exact match with constant mode when `current_cc == projected_cc_5y == projected_cc_10y`.
    *   Terminal PE Check: Boundary tests for `g_implied` thresholds (`3.5%`, `5.0%`), hard cap (`> 28x`), and edge case `discount_rate <= growth_10y`.
    *   Value Distribution: Sum of all 11 bars equals `total_value`.
*   **Static Analysis:** `just check` green.
*   **Manual UI Checks:**
    *   `INGR` at constant 83% CC reduces FCF PV to `~$55.96` with TV unchanged; linear mode approximates `~$55.96`.
    *   High `terminal_pe` (e.g., `30x` at `9%` discount rate and `95%` CC) triggers 🔴 warning showing `g_implied ≈ 5.6%`.
    *   Chart and `Terminal Value Share` badge update dynamically on every slider change.
