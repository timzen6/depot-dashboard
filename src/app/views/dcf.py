"""Pure Streamlit rendering for the Reverse DCF simulation page.

Invalid or missing model median history displays as N/A without changing scenario math;
terminal-P/E defaults still use a finite positive anchor.
"""

from __future__ import annotations

import math
from dataclasses import asdict
from datetime import date
from typing import TYPE_CHECKING, Literal, cast

import plotly.express as px
import polars as pl
import streamlit as st

import src.app.logic.dcf as logic
from src.analysis.fx import FXEngine
from src.app.logic.dcf import CurrentStockData, DCFInputs, DCFResult
from src.app.logic.stock_detail import get_model_reference
from src.app.views.colors import COLOR_SCALE_CONTRAST, Colors
from src.app.views.constants import CURRENCY_SYMBOLS, assign_info_emojis
from src.app.views.stock_detail import render_fcf_yield_chart, render_pe_ratio_chart

if TYPE_CHECKING:
    from src.research.dataset import MarketDataset

GRANULARITY_LABELS = {
    "per_year": "Per year (11 bars)",
    "buckets": "5-year buckets (stacked years, 3 bars)",
    "per_year_no_tv": "Per year, excl. terminal (10 bars)",
}


def _clamp(value: float, min_value: float, max_value: float) -> float:
    """Keep slider defaults inside their bounds (Streamlit raises otherwise)."""
    return float(min(max(value, min_value), max_value))


def _finite_positive(value: float | None) -> float | None:
    if value is None or not math.isfinite(value) or value <= 0:
        return None
    return value


def _format_model_median_pe(value: float | None) -> str:
    valid_value = _finite_positive(value)
    return f"{valid_value:.1f}x" if valid_value is not None else "N/A"


def _format_percent(value: float | None) -> str:
    return f"{value:.1%}" if value is not None and math.isfinite(value) else "N/A"


def _format_multiple(value: float | None) -> str:
    return f"{value:.1f}x" if value is not None and math.isfinite(value) else "N/A"


def _format_eur(value: float | None) -> str:
    return f"{value:,.2f} €" if value is not None and math.isfinite(value) else "N/A"


def _eur_caption(value: float | None, fx_reason: str | None) -> str:
    if value is None or not math.isfinite(value):
        reason = f" ({fx_reason})" if fx_reason else ""
        return f"EUR: N/A{reason}"
    return f"EUR: {_format_eur(value)}"


def _format_native(value: float | None, currency_symbol: str = "") -> str:
    if value is None or not math.isfinite(value):
        return "N/A"
    return f"{value:.2f} {currency_symbol}".strip()


def _strict_eur(
    amount: float | None,
    source_currency: str | None,
    on_date: date | None,
    fx_engine: FXEngine,
) -> tuple[float | None, str | None]:
    if amount is None or not math.isfinite(amount):
        return None, "invalid native amount for EUR conversion"
    return fx_engine.convert_amount(
        amount=amount,
        date=on_date,
        source_currency=source_currency,
        strict=True,
    )


def _terminal_pe_default(data: CurrentStockData) -> float:
    """Prefer a valid sector anchor without letting bad history break the slider."""
    sector_pe = _finite_positive(data.sector_pe)
    if sector_pe is not None:
        return _clamp(sector_pe, 5, 50)
    median_pe = _finite_positive(data.median_pe)
    if median_pe is not None:
        return _clamp(median_pe, 5, 50)
    return 15.0


def display_selection_headline(ticker: str, metadata: pl.DataFrame) -> None:
    company_row = metadata.filter(pl.col("ticker") == ticker).pipe(assign_info_emojis)
    company_name = company_row.select("name").item()
    info_emoji = company_row.select("info").item()
    st.header(f"Simulation for {company_name} ({ticker}) {info_emoji}")


def display_relevant_data(
    ticker: str,
    data: MarketDataset,
    current_data: CurrentStockData,
    fx_engine: FXEngine,
) -> None:
    price_currency_symbol = CURRENCY_SYMBOLS.get(
        current_data.price_currency, current_data.price_currency
    )
    current_price_eur, current_price_fx_reason = _strict_eur(
        current_data.current_price,
        current_data.price_currency,
        current_data.current_price_date,
        fx_engine,
    )

    annual_fundamentals = data.fundamentals.filter(
        (pl.col("ticker") == ticker) & (pl.col("period_type") == "annual")
    )
    fund = (
        annual_fundamentals.select(["date", "net_profit_margin", "revenue_growth"])
        .rename(
            {
                "net_profit_margin": "Net Profit Margin",
                "revenue_growth": "Revenue Growth",
            }
        )
        .unpivot(
            index="date",
            variable_name="metric",
            value_name="value",
        )
        .with_columns(pl.col("value") * 100)
        .sort(["metric", "date"])
    )
    current_margin = (
        fund.filter(pl.col("metric") == "Net Profit Margin").select("value").tail(1).item()
    )
    current_growth = (
        fund.filter(pl.col("metric") == "Revenue Growth").select("value").tail(1).item()
    )
    report_date = (
        current_data.observed_fcf_report_date.isoformat()
        if current_data.observed_fcf_report_date is not None
        else "N/A"
    )
    fcf_source = current_data.observed_fcf_source
    fcf_yield_label = (
        f"Current FCF Yield ({fcf_source})" if fcf_source != "N/A" else "Current FCF Yield"
    )

    col1, col2 = st.columns([3, 2])
    with col2:
        sub_col_1, sub_col_2 = st.columns(2)
        with sub_col_1:
            st.metric("Current Net Profit Margin", f"{current_margin:.1f}%")
            st.metric(
                "Curr Cash Conversion",
                f"{current_data.cash_conversion_ratio * 100:.1f}%",
            )
            st.metric("Model Median P/E", _format_model_median_pe(current_data.median_pe))
        with sub_col_2:
            st.metric("Current Revenue Growth", f"{current_growth:.1f}%")
            st.metric(
                "Mean Cash Conversion",
                f"{current_data.mean_cash_conversion_ratio * 100:.1f}%",
            )
            st.metric("Current PE", f"{current_data.current_pe:.1f}")
        st.metric("Sector PE", f"{current_data.sector_pe:.1f}")
        price_col, fcf_yield_col = st.columns(2)
        with price_col:
            st.metric(
                "Current Price",
                f"{current_data.current_price:.2f} {price_currency_symbol}",
            )
            st.caption(_eur_caption(current_price_eur, current_price_fx_reason))
        with fcf_yield_col:
            st.metric(
                fcf_yield_label,
                _format_percent(current_data.observed_fcf_yield),
            )
            if (
                fcf_source == "TTM"
                and current_data.annual_fcf_yield is not None
                and math.isfinite(current_data.annual_fcf_yield)
            ):
                st.caption(f"Annual FCF Yield: {_format_percent(current_data.annual_fcf_yield)}")
    with col1:
        margin_tab, cash_tab, valuation_tab = st.tabs(
            ["Margin & Growth", "Cash Conversion", "P/E & FCF Yield"]
        )
        with margin_tab:
            fig = px.bar(
                fund,
                x="date",
                y="value",
                color="metric",
                barmode="group",
                color_discrete_sequence=COLOR_SCALE_CONTRAST,
            )
            fig.update_layout(
                height=300,
                legend_title_text="",
                xaxis_title="Date",
                yaxis_title="Value (%)",
                margin={"t": 20, "b": 20, "l": 40, "r": 20},
            )
            st.plotly_chart(fig, use_container_width=True)
        with cash_tab:
            if "cash_conversion_ratio" not in annual_fundamentals.columns:
                st.info("Cash conversion data not available.")
            else:
                cash_conversion = (
                    annual_fundamentals.select(["date", "cash_conversion_ratio"])
                    .filter(
                        pl.col("cash_conversion_ratio").is_not_null()
                        & pl.col("cash_conversion_ratio").is_finite()
                    )
                    .with_columns(
                        (pl.col("cash_conversion_ratio") * 100).alias("Cash Conversion (%)")
                    )
                    .sort("date")
                )
                if cash_conversion.is_empty():
                    st.info("Cash conversion data not available.")
                else:
                    fig = px.bar(
                        cash_conversion,
                        x="date",
                        y="Cash Conversion (%)",
                        color_discrete_sequence=[Colors.blue],
                    )
                    fig.add_hline(
                        y=100,
                        line_dash="dash",
                        line_color=Colors.amber,
                        annotation_text="100%",
                    )
                    fig.update_layout(
                        height=300,
                        showlegend=False,
                        xaxis_title="Date",
                        yaxis_title="Cash Conversion (%)",
                        margin={"t": 20, "b": 20, "l": 40, "r": 20},
                    )
                    st.plotly_chart(fig, use_container_width=True)
        with valuation_tab:
            prices = data.prices.filter(pl.col("ticker") == ticker)
            pe_reference = get_model_reference(data.valuation_baselines, ticker, "pe_ratio")
            fcf_reference = get_model_reference(data.valuation_baselines, ticker, "fcf_yield")
            valuation_chart_height = 300
            pe_col, fcf_col = st.columns(2)
            with pe_col:
                render_pe_ratio_chart(
                    prices,
                    ticker,
                    model_reference=pe_reference,
                    height=valuation_chart_height,
                )
            with fcf_col:
                render_fcf_yield_chart(
                    prices,
                    ticker,
                    fx_engine,
                    use_log=False,
                    model_reference=fcf_reference,
                    height=valuation_chart_height,
                )

    with st.expander("Metric definitions & provenance"):
        st.markdown(
            f"""
- **Report date:** {report_date}
- **FCF provenance:** {fcf_source}
- **Observed:** `FCF₀ / shares / P₀`
- **Annual:** `Annual FCF / shares / P₀`
- **Implied Y1:** `FCF₁ / V_DCF`
- **Forward Y1:** `FCF₁ / P₀`
- **Currency comparability:** FCF yields are N/A when FCF and price currencies differ.
- **Strict EUR:** Strict historical FX only; failures never fall back to native currency.
"""
        )


def tv_share_status(tv_share: float) -> tuple[str, str]:
    """Calibrated traffic-light label for the terminal value share of total value."""
    if tv_share > logic.TV_SHARE_YELLOW_MAX:
        return "red", "High TV dominance — stress test recommended"
    if tv_share >= logic.TV_SHARE_GREEN_MAX:
        return "orange", "Elevated TV sensitivity"
    return "green", "Robust"


def display_dcf_result(result: DCFResult, data: CurrentStockData, fx_engine: FXEngine) -> None:
    currency_symbol = CURRENCY_SYMBOLS.get(data.currency, data.currency)
    price_currency_symbol = CURRENCY_SYMBOLS.get(data.price_currency, data.price_currency)
    value_eur, value_fx_reason = _strict_eur(
        result.total_value_per_share,
        data.currency,
        data.current_price_date,
        fx_engine,
    )
    st.subheader("DCF Simulation Result")
    value_premium = (
        result.total_value_per_share / data.current_price - 1
        if logic.currencies_comparable(data.currency, data.price_currency)
        and _finite_positive(data.current_price) is not None
        and result.total_value_per_share is not None
        and math.isfinite(result.total_value_per_share)
        else None
    )
    st.metric(
        "Value per Share",
        _format_native(result.total_value_per_share, currency_symbol),
        delta=(
            f"{value_premium:+.1%} vs. current {data.current_price:.2f} {price_currency_symbol}"
            if value_premium is not None
            else None
        ),
    )
    st.caption(_eur_caption(value_eur, value_fx_reason))
    st.metric("Implied P/E", _format_multiple(result.implied_pe))
    yield_col1, yield_col2 = st.columns(2)
    with yield_col1:
        st.metric(
            "Implied FCF Yield @ DCF Value (Y1)",
            _format_percent(result.implied_fcf_yield_y1),
        )
    with yield_col2:
        st.metric(
            "Forward FCF Yield @ Current Price (Y1)",
            _format_percent(result.forward_fcf_yield_y1),
        )

    # FCF PV + Terminal Value = Value per Share
    metric_col1, metric_col2, metric_col3 = st.columns(3)
    with metric_col1:
        st.metric("FCF PV per Share", _format_native(result.pv_fcf_per_share, currency_symbol))
    with metric_col2:
        st.metric(
            "Terminal Value per Share",
            _format_native(result.terminal_value_per_share, currency_symbol),
        )
    with metric_col3:
        st.metric("Total Company Value", f"{result.total_value / 1e9:.2f}B {currency_symbol}")

    # Percentage of the total value that sits in the terminal value
    if result.tv_share is None:
        st.metric("Terminal Value Share", "N/A")
    else:
        badge_color, badge_label = tv_share_status(result.tv_share)
        st.metric("Terminal Value Share", f"{result.tv_share:.1%}")
        st.markdown(f":{badge_color}[**{badge_label}**]")


def _copy_single_scenario(ticker: str, target_prefixes: tuple[str, ...]) -> None:
    """Copy current widget values once, leaving subsequent scenario edits independent."""
    source_prefix = f"single_{ticker}_"
    single_values = [
        (key[len(source_prefix) :], value)
        for key, value in st.session_state.items()
        if isinstance(key, str) and key.startswith(source_prefix)
    ]
    for target_prefix in target_prefixes:
        for suffix, value in single_values:
            st.session_state[f"{target_prefix}{suffix}"] = value


def display_scenario_copy_controls(ticker: str) -> None:
    help_text = "Copy current Single Scenario inputs once; later edits stay independent."
    copy_both_col, copy_a_col, copy_b_col = st.columns(3)
    with copy_both_col:
        if st.button(
            "Copy Single → A & B",
            key=f"copy_single_a_b_{ticker}",
            help=help_text,
        ):
            _copy_single_scenario(
                ticker,
                (f"scenario_a_{ticker}_", f"scenario_b_{ticker}_"),
            )
    with copy_a_col:
        if st.button(
            "Copy Single → A",
            key=f"copy_single_a_{ticker}",
            help=help_text,
        ):
            _copy_single_scenario(ticker, (f"scenario_a_{ticker}_",))
    with copy_b_col:
        if st.button(
            "Copy Single → B",
            key=f"copy_single_b_{ticker}",
            help=help_text,
        ):
            _copy_single_scenario(ticker, (f"scenario_b_{ticker}_",))


def display_scenario_comparison(
    result_a: DCFResult,
    result_b: DCFResult,
    data: CurrentStockData,
    fx_engine: FXEngine,
) -> None:
    st.subheader("Scenario A vs. B")
    currency_symbol = CURRENCY_SYMBOLS.get(data.currency, data.currency)
    columns = st.columns(2)
    for column, label, result in zip(
        columns, ("Scenario A", "Scenario B"), (result_a, result_b), strict=True
    ):
        value_eur, value_fx_reason = _strict_eur(
            result.total_value_per_share,
            data.currency,
            data.current_price_date,
            fx_engine,
        )
        with column:
            st.markdown(f"### {label}")
            st.metric(
                f"{label} Value per Share",
                _format_native(result.total_value_per_share, currency_symbol),
            )
            st.caption(_eur_caption(value_eur, value_fx_reason))
            st.metric(f"{label} Implied P/E", _format_multiple(result.implied_pe))
            st.metric(
                f"{label} Implied FCF Yield @ DCF Value (Y1)",
                _format_percent(result.implied_fcf_yield_y1),
            )
            st.metric(
                f"{label} Forward FCF Yield @ Current Price (Y1)",
                _format_percent(result.forward_fcf_yield_y1),
            )
            st.metric(f"{label} Terminal Value Share", _format_percent(result.tv_share))


def display_terminal_pe_check(result: DCFResult, data: CurrentStockData) -> None:
    """Reverse Gordon Growth plausibility guardrail for the terminal PE (traffic light)."""
    pe_check = result.terminal_pe_check
    st.divider()
    icons = {"ok": "🟢", "warn": "🟡", "error": "🔴"}
    st.markdown(f"#### {icons[pe_check.status]} Terminal PE Check — {pe_check.summary}")
    check_cols = st.columns(3)
    with check_cols[0]:
        st.metric(
            "Implied g (∞)",
            f"{pe_check.implied_g:.2%}" if pe_check.implied_g is not None else "n/a",
            help="Perpetual growth rate implied by the terminal PE (reverse Gordon Growth): "
            "g = (PE × discount rate − CC₁₀) / (PE + CC₁₀).",
        )
    with check_cols[1]:
        st.metric(
            "Fair PE (at 10y g)",
            f"{pe_check.implied_pe:.1f}x" if pe_check.implied_pe is not None else "n/a",
            help="Terminal PE Gordon Growth would justify if the projected 10y growth "
            "persisted forever: PE = CC₁₀ × (1 + g₁₀) / (r − g₁₀).",
        )
    with check_cols[2]:
        st.metric(
            "Model Median P/E",
            _format_model_median_pe(data.median_pe),
            help="Reliable five-year monthly model median P/E (P50) as reference — it reflects "
            "past growth, not perpetual growth. N/A when unavailable or invalid.",
        )
    status_box = {"ok": st.success, "warn": st.warning, "error": st.error}[pe_check.status]
    if pe_check.implied_g is not None:
        status_box(
            f"Implied perpetual growth {pe_check.implied_g:.2%} "
            f"(ceiling {logic.G_IMPLIED_YELLOW_MAX:.1%}) — {pe_check.summary}."
        )
    else:
        status_box(pe_check.summary)
    with st.expander("Show details"):
        st.markdown("\n\n".join(pe_check.messages))


def display_value_distribution(
    data: CurrentStockData, inputs: DCFInputs, tv_share: float | None
) -> None:
    """Value distribution chart: discounted FCF per share + discounted terminal value.

    The terminal bar usually dwarfs the 10 yearly bars, so the granularity selector
    offers stacked 5-year buckets (per-year segments stay visible) or a terminal-free
    per-year view where the yearly nuances get the full y-axis.
    """
    st.subheader("Annual Value Distribution")
    distribution = logic.compute_value_distribution(data, inputs)
    if distribution.is_empty() or tv_share is None:
        st.info("Value distribution unavailable: check diluted shares and total value.")
        return
    badge_color, _ = tv_share_status(tv_share)
    tv_color = {"red": Colors.red, "orange": Colors.yellow, "green": Colors.green}[badge_color]

    granularity = (
        st.segmented_control(
            "Granularity",
            options=list(GRANULARITY_LABELS),
            default="per_year",
            format_func=GRANULARITY_LABELS.__getitem__,
        )
        or "per_year"
    )

    caption = (
        "Discounted free cash flow per share vs. the discounted terminal value. "
        f":{badge_color}[**{tv_share:.1%}** of the total value comes from the terminal value.]"
    )
    if granularity == "per_year_no_tv":
        caption += " (terminal bar hidden)"
    st.caption(caption)

    value_label = f"Discounted value per share ({data.currency})"
    if granularity == "buckets":
        chart_df = logic.stack_value_distribution(distribution)
        year_colors = px.colors.sample_colorscale(
            px.colors.sequential.Blues, [i / 9 for i in range(10)]
        )
        color_map = {f"Year {y}": year_colors[y - 1] for y in range(1, 11)}
        color_map["Terminal Value"] = tv_color
        fig = px.bar(
            chart_df,
            x="bucket",
            y="value_per_share",
            color="segment",
            barmode="stack",
            color_discrete_map=color_map,
            category_orders={
                "bucket": ["Years 1-5", "Years 6-10", "Terminal Value"],
                "segment": [f"Year {y}" for y in range(1, 11)] + ["Terminal Value"],
            },
            labels={"bucket": "", "segment": "", "value_per_share": value_label},
        )
        # %{data.name} = the year segment (trace name) inside each stacked bucket
        hovertemplate = (
            f"%{{x}} — %{{data.name}}<br>Discounted value: %{{y:.2f}} {data.currency}"
            "<extra></extra>"
        )
    else:
        chart_df = distribution
        if granularity == "per_year_no_tv":
            chart_df = chart_df.filter(~pl.col("is_terminal"))
        fig = px.bar(
            chart_df,
            x="label",
            y="value_per_share",
            color="is_terminal",
            color_discrete_map={False: Colors.light_blue, True: tv_color},
            category_orders={"label": chart_df["label"].to_list()},
            labels={"label": "", "value_per_share": value_label, "is_terminal": ""},
        )
        hovertemplate = f"%{{x}}<br>Discounted value: %{{y:.2f}} {data.currency}<extra></extra>"
    fig.update_traces(hovertemplate=hovertemplate)
    fig.update_layout(
        showlegend=False,
        height=400,
        margin={"t": 20, "b": 20, "l": 40, "r": 20},
        bargap=0.25,
    )
    st.plotly_chart(fig, use_container_width=True)


def display_json_export(data: CurrentStockData, inputs: DCFInputs, result: DCFResult) -> None:
    with st.expander("LLM ready data (for debugging and export)"):
        st.json(
            {
                "current_stock_data": asdict(data),
                "dcf_inputs": asdict(inputs),
                "dcf_result": asdict(result),
            }
        )


def display_scenario_json_export(
    data: CurrentStockData,
    inputs_a: DCFInputs,
    result_a: DCFResult,
    inputs_b: DCFInputs,
    result_b: DCFResult,
) -> None:
    with st.expander("LLM ready data for Scenario A vs. B (for debugging and export)"):
        st.json(
            {
                "current_stock_data": asdict(data),
                "scenario_a": {
                    "dcf_inputs": asdict(inputs_a),
                    "dcf_result": asdict(result_a),
                },
                "scenario_b": {
                    "dcf_inputs": asdict(inputs_b),
                    "dcf_result": asdict(result_b),
                },
            }
        )


def display_input_form(
    data: CurrentStockData,
    *,
    key_prefix: str,
    heading: str = "DCF Simulation Inputs",
) -> DCFInputs:
    st.subheader(heading)
    margin_max = 80.0
    margin_step = 0.5
    cc_max = 120.0
    growth_min, growth_max, growth_step = -10.0, 30.0, 0.5

    # Flat default: the margin starts at the current level (no assumed expansion)
    default_margin_pct = _clamp(round(data.profit_margin * 100), 0.0, margin_max)
    default_growth_pct = _clamp(round(data.mean_revenue_growth * 100), 0.0, growth_max)
    default_cc_pct = _clamp(round(min(data.mean_cash_conversion_ratio, 1.0) * 100), 0.0, cc_max)

    # Margin mode mirrors the cash conversion mode below: one slider (constant)
    # vs. two sliders (5y & 10y) shown side by side.
    margin_mode = (
        st.segmented_control(
            "Profit Margin Mode",
            key=f"{key_prefix}_margin_mode",
            options=["constant", "linear"],
            default="constant",
            format_func=lambda mode: (
                "Constant margin (one slider)"
                if mode == "constant"
                else "5y & 10y margin (two sliders)"
            ),
        )
        or "constant"
    )
    if margin_mode == "constant":
        # One slider: margin reached by Year 5, then constant through Year 10
        projected_margin_5y = projected_margin_10y = st.slider(
            "Profit Margin (constant from Year 5)",
            key=f"{key_prefix}_margin_constant",
            format="%.1f%%",
            min_value=0.0,
            max_value=margin_max,
            value=default_margin_pct,
            step=margin_step,
        )
    else:
        margin_col1, margin_col2 = st.columns(2)
        with margin_col1:
            projected_margin_5y = st.slider(
                "Projected Profit Margin in 5 Years",
                key=f"{key_prefix}_margin_5y",
                format="%.1f%%",
                min_value=0.0,
                max_value=margin_max,
                value=default_margin_pct,
                step=margin_step,
            )
        with margin_col2:
            projected_margin_10y = st.slider(
                "Projected Profit Margin in 10 Years",
                key=f"{key_prefix}_margin_10y",
                format="%.1f%%",
                min_value=0.0,
                max_value=margin_max,
                value=default_margin_pct,
                step=margin_step,
            )
    growth_col1, growth_col2 = st.columns(2)
    with growth_col1:
        projected_growth_5y = st.slider(
            "Projected Revenue Growth Rate in 5 Years",
            key=f"{key_prefix}_growth_5y",
            format="%.1f%%",
            min_value=growth_min,
            max_value=growth_max,
            value=default_growth_pct,
            step=growth_step,
        )
    with growth_col2:
        projected_growth_10y = st.slider(
            "Projected Revenue Growth Rate in 10 Years",
            key=f"{key_prefix}_growth_10y",
            format="%.1f%%",
            min_value=growth_min,
            max_value=growth_max,
            value=default_growth_pct,
            step=growth_step,
        )
    discount_rate = st.slider(
        "Discount Rate",
        key=f"{key_prefix}_discount_rate",
        format="%.1f%%",
        min_value=1.0,
        max_value=20.0,
        value=10.0,
        step=0.5,
    )

    # --- Cash Conversion guardrail (FCF = Net Income * CC) ---
    cc_mode = cast(
        "Literal['constant', 'linear']",
        st.segmented_control(
            "Cash Conversion Mode",
            key=f"{key_prefix}_cc_mode",
            options=["constant", "linear"],
            default="constant",
            format_func=lambda mode: (
                "Constant CC (all years)"
                if mode == "constant"
                else "Linear CC (current → 5y → 10y)"
            ),
        )
        or "constant",
    )
    if cc_mode == "constant":
        constant_cc = projected_cc_5y = projected_cc_10y = st.slider(
            "Constant Cash Conversion (Years 1–10)",
            key=f"{key_prefix}_cc_constant",
            format="%.1f%%",
            min_value=0.0,
            max_value=cc_max,
            value=default_cc_pct,
            step=1.0,
        )
    else:
        st.caption(
            f"Current cash conversion: {data.cash_conversion_ratio:.1%} "
            f"(mean: {data.mean_cash_conversion_ratio:.1%}) — "
            "Years 1–5 interpolate from the current CC"
        )
        cc_col1, cc_col2 = st.columns(2)
        with cc_col1:
            projected_cc_5y = st.slider(
                "Projected Cash Conversion in 5 Years",
                key=f"{key_prefix}_cc_5y",
                format="%.1f%%",
                min_value=0.0,
                max_value=cc_max,
                value=default_cc_pct,
                step=1.0,
            )
        with cc_col2:
            projected_cc_10y = st.slider(
                "Projected Cash Conversion in 10 Years",
                key=f"{key_prefix}_cc_10y",
                format="%.1f%%",
                min_value=0.0,
                max_value=cc_max,
                value=default_cc_pct,
                step=1.0,
            )
        constant_cc = projected_cc_10y  # unused in linear mode

    # --- Terminal PE slider (plausibility check is rendered next to the results) ---
    terminal_pe = st.slider(
        "Terminal PE Ratio",
        key=f"{key_prefix}_terminal_pe",
        min_value=5,
        max_value=50,
        value=int(_terminal_pe_default(data)),
        step=1,
    )
    st.caption("The terminal PE plausibility check (traffic light) is shown below the results →")

    inputs = DCFInputs(
        projected_margin_5y=projected_margin_5y / 100,
        projected_margin_10y=projected_margin_10y / 100,
        projected_growth_5y=projected_growth_5y / 100,
        projected_growth_10y=projected_growth_10y / 100,
        discount_rate=discount_rate / 100,
        terminal_pe=terminal_pe,
        cc_mode=cc_mode,
        constant_cc=constant_cc / 100,
        projected_cc_5y=projected_cc_5y / 100,
        projected_cc_10y=projected_cc_10y / 100,
    )
    cc_warning = logic.cc_soft_cap_warning(inputs)
    if cc_warning is not None:
        st.warning(cc_warning)
    return inputs
