"""Compact Screener tables with financial details disclosed on selection.

Timing badges use the same classes as the Entry overview.
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING

import pandas as pd
import plotly.express as px
import polars as pl
import streamlit as st

from src.analysis.timing import (
    TACTICAL_CLASSES,
    VALUATION_CLASSES,
    classify_percentile,
    classify_z_score,
)
from src.analysis.valuation_baseline import BASELINE_QUANTILES
from src.app.logic.common import get_strategy_factor_profiles
from src.app.views.colors import (
    COLOR_SCALE_CONTRAST,
    SCREENER_VALUATION_COLORS,
    Colors,
)
from src.app.views.constants import get_valid_portfolios
from src.app.views.tables import key_to_selected_tickers, prepare_ticker_selection

if TYPE_CHECKING:
    from collections.abc import Sequence

    from src.core.strategy_engine import StrategyEngine
    from src.research.dataset import MarketDataset


def render_factor_overview_chart(
    selected_tickers: list[str],
    metadata: pl.DataFrame,
    strategy_engine: StrategyEngine,
    n_subplots_max: int = 5,
) -> None:
    if selected_tickers and len(selected_tickers) <= n_subplots_max:
        factor_profiles = get_strategy_factor_profiles(
            metadata.filter(pl.col("ticker").is_in(selected_tickers)).select(["ticker", "sector"]),
            strategy_engine,
        ).with_columns(
            pl.when(pl.col("is_sector_reference"))
            .then(pl.lit("Sector Reference"))
            .otherwise(pl.lit("Stock Profile"))
            .alias("is_sector_reference"),
            pl.col("factor").replace(strategy_engine.factor_mapping),
        )
        fig_factors = px.bar(
            factor_profiles,
            x="factor",
            y="value",
            color="is_sector_reference",
            barmode="group",
            facet_row="ticker",
            color_discrete_sequence=COLOR_SCALE_CONTRAST,
            height=150 + (100 * len(selected_tickers)),
        )
        fig_factors.update_yaxes(
            range=[0, 0.8],
            # hide tick values
            tickvals=[],
        )

        fig_factors.update_layout(
            title="Stock Strategy Factor Profile",
            template="plotly_white",
            legend_title_text="",
            xaxis_title="",
            yaxis_title="",
        )
        # set y-axis title for all traces
        for i in range(len(fig_factors.layout.annotations)):
            if "ticker=" in fig_factors.layout.annotations[i].text:
                fig_factors.layout.annotations[i].text = fig_factors.layout.annotations[
                    i
                ].text.replace("ticker=", "")
        # Set all y-axis titles to empty string
        for axis in fig_factors.layout:
            if axis.startswith("yaxis"):
                fig_factors.layout[axis]["title"] = ""

        st.plotly_chart(fig_factors, use_container_width=True)
    else:
        st.info("Select up to 5 stocks to see their factor profiles here.")


def render_sidebar_selection(
    portfolio_dict: dict[str, list[str]],
    all_sectors: list[str],
    default_portfolios: list[str] | None = None,
) -> tuple[list[str], list[str]]:
    # Keep only configured defaults that actually exist as portfolios
    selection_defaults = {
        "portfolio_filter": get_valid_portfolios(portfolio_dict, default_portfolios or []),
        "sector_filter": [],
    }
    for key, default in selection_defaults.items():
        if key not in st.session_state:
            st.session_state[key] = default

    portfolio_filter = st.sidebar.multiselect(
        "Select portfolios",
        options=list(portfolio_dict.keys()),
        help="Filter stocks by portfolios. If none selected, all stocks are shown.",
        key="portfolio_filter",
    )
    sector_filter = st.sidebar.multiselect(
        "Select sectors",
        options=all_sectors,
        help="Filter stocks by sectors. If none selected, all stocks are shown.",
        key="sector_filter",
    )

    st.sidebar.button(
        "Clear Filters",
        on_click=lambda: st.session_state.update(selection_defaults),
        type="primary",
    )
    return portfolio_filter, sector_filter


def color_total_payout_warning(val: float) -> str:
    """Warn when total payout exceeds 100% of FCF (returning more cash than generated)."""
    if pd.isna(val) or val <= 100.0:
        return ""
    return f"background-color: {Colors.light_red}; color: white"


def color_cash_conversion_warning(val: float) -> str:
    """Warn on weak cash conversion (<80%), highlight strong earnings quality (>=100%)."""
    if pd.isna(val):
        return ""
    if val < 80.0:
        return f"background-color: {Colors.light_red}; color: white"
    if val >= 100.0:
        return f"background-color: {Colors.light_green}; color: black"
    return ""


def baseline_color_band(
    value: float | None,
    quantiles: Sequence[float | None],
    *,
    lower_is_better: bool,
) -> int | None:
    """Map values to empirical P20/P35/P65/P80 boundaries, mirrored for FCF yield."""
    if value is None or not math.isfinite(value) or len(quantiles) != len(BASELINE_QUANTILES):
        return None
    levels: list[float] = []
    for quantile in quantiles:
        if quantile is None or not math.isfinite(quantile):
            return None
        levels.append(float(quantile))
    if any(left >= right for left, right in zip(levels, levels[1:], strict=False)):
        return None
    if lower_is_better:
        if value <= levels[0]:
            return 0
        if value <= levels[1]:
            return 1
        if value <= levels[3]:
            return 2
        if value <= levels[4]:
            return 3
        return 4
    if value >= levels[4]:
        return 0
    if value >= levels[3]:
        return 1
    if value >= levels[1]:
        return 2
    if value >= levels[0]:
        return 3
    return 4


def color_screener_valuation(
    value: float | None,
    status: str | None,
    current_eligible: bool | None,
    model_reliable: bool | None,
    quantiles: Sequence[float | None],
    *,
    lower_is_better: bool,
) -> str:
    """Color only current, eligible values with a reliable historical baseline."""
    if (
        status not in {"good", "fair", "elevated", "outside"}
        or not current_eligible
        or not model_reliable
    ):
        return ""
    band = baseline_color_band(value, quantiles, lower_is_better=lower_is_better)
    if band is None or not SCREENER_VALUATION_COLORS[band]:
        return ""
    text_color = "white" if band in {0, 4} else "black"
    return f"background-color: {SCREENER_VALUATION_COLORS[band]}; color: {text_color}"


def render_info_table(filtered_metadata: pl.DataFrame) -> list[str]:
    """Optionally narrow the comparison to a subset of the filtered universe."""
    tickers = filtered_metadata["ticker"].to_list()
    selection_key = "stock_screener_table"
    widget_key, on_select = prepare_ticker_selection(selection_key, tickers)
    st.dataframe(
        filtered_metadata.select("name", "ticker", "info"),
        column_config={
            "name": st.column_config.TextColumn("Name", width="medium"),
            "ticker": st.column_config.TextColumn("Ticker", width="small"),
            "info": st.column_config.TextColumn("Info", width="small"),
        },
        selection_mode="multi-row",
        key=widget_key,
        on_select=on_select,
        hide_index=True,
        height=240,
    )
    return key_to_selected_tickers(selection_key, tickers) or tickers


def render_screener_legend() -> None:
    """Explain the comparison and progressively disclosed detail columns in display order."""
    valuation_classes = " · ".join(
        f"{icon} {label} ({value_range})"
        for (_, icon, label), value_range in zip(
            VALUATION_CLASSES,
            ("<10%", "10% to <30%", "30% to <70%", "70% to <90%", "≥90%"),
            strict=True,
        )
    )
    tactical_classes = " · ".join(
        f"{icon} {label} ({value_range})"
        for (_, icon, label), value_range in zip(
            TACTICAL_CLASSES,
            ("z ≤ -2", "-2 < z ≤ -1", "-1 < z < 1", "1 ≤ z < 2", "z ≥ 2"),
            strict=True,
        )
    )
    with st.expander("Comparison legend"):
        st.markdown("**Overview — Watchlist Comparison**")
        st.markdown(
            "- **💶 Price (€):** latest strict-EUR close. **EUR price note** appears only when "
            "the close or conversion is unavailable; native prices are never substituted.\n"
            "- **💰 P/E:** current trailing P/E from the shared baseline; lower is greener.\n"
            "- **💰 Med P/E:** model-only historical P50. It stays blank when model history is "
            "unreliable; curated anchors never replace it.\n"
            "- **💰 Fwd P/E:** forward P/E estimate supplied in asset metadata, distinct from "
            "the trailing baseline P/E.\n"
            "- **💰 FCF %:** current free-cash-flow yield in percent; higher is greener.\n"
            "- **💎 ROCE / 💎 EBIT %:** profitability percentages from the latest fundamental "
            "report; blank when unavailable or non-finite.\n"
            "- **🚀 5Y Avg Growth:** geometric mean of the longest chain of 3–5 contiguous "
            "valid positive-revenue annual changes ending at the latest report; blank when "
            "unavailable."
        )
        st.markdown(
            "**Valuation colors:** P/E uses <= P20 strong green, (P20, P35] soft green, "
            "(P35, P65] no fill, (P65, P80] amber, and > P80 red; FCF % is mirrored. "
            "No fill also means Neutral, ineligible/stale, unreliable, tied, or missing data."
        )
        st.markdown(f"**⏱️ Valuation Class — SMA200:** {valuation_classes}")
        st.caption(
            "Valuation class is the three-year percentile of local-price distance to SMA200; "
            "lower percentiles indicate deeper pullbacks. — = unavailable."
        )

        st.markdown("**Optional details — select comparison rows**")
        st.markdown(f"**⏱️ Tactical Class — 50-session Z-score:** {tactical_classes}")
        st.caption(
            "Tactical class compares the local close with its 50-session mean in standard "
            "deviations (z). — = unavailable."
        )
        st.markdown(
            "- **💶 Market Cap (EUR):** latest close times diluted shares in strict EUR, "
            "shown compactly while retaining numeric sorting; blank when unavailable.\n"
            "- **Revenue Growth (YoY):** latest reported annual revenue growth in percent.\n"
            "- **💸 Payout:** dividends plus buybacks as a percentage of free cash flow; red "
            "above 100%, blank when FCF is missing or non-positive.\n"
            "- **💧 Cash Conv.:** free cash flow divided by net income; red below 80%, green at "
            "100% or above, and unfilled between those levels.\n"
            "- **🏰 Debt/EBIT:** net debt divided by EBIT; blank when inputs are unavailable or "
            "EBIT is non-positive.\n"
            "- **📈 30d (€):** sparkline of the last 30 available strict-EUR closes; conversion "
            "gaps remain visible rather than being filled with native prices."
        )


def render_stats_table(df_prices_latest: pl.DataFrame) -> list[str]:
    """Compare valuations and timing before revealing the selected financial details."""
    selection_key = "plot_selection_table"
    tickers = df_prices_latest["ticker"].to_list()
    widget_key, on_select = prepare_ticker_selection(selection_key, tickers)
    columns = [
        "name",
        "close",
        "pe_ratio",
        "median_pe",
        "forward_pe",
        "fcf_yield",
        "roce",
        "ebit_margin",
        "revenue_growth_5y_avg",
        "valuation_badge",
    ]
    if df_prices_latest["close_fx_reason"].is_not_null().any():
        columns.insert(2, "close_fx_reason")
    display = df_prices_latest.with_columns(
        pl.col("valuation_rank")
        .map_elements(classify_percentile, return_dtype=pl.String, skip_nulls=False)
        .str.split(" ")
        .list.first()
        .alias("valuation_badge"),
    )
    style_columns = ["pe_status", "fcf_status"]
    for prefix in ("pe", "fcf"):
        style_columns.extend([f"{prefix}_current_eligible", f"{prefix}_model_reliable"])
        style_columns.extend(f"{prefix}_{quantile}" for quantile in BASELINE_QUANTILES)
    records = display.select(*columns, *style_columns).to_dicts()
    display_frame = display.select(*columns).to_pandas()
    styles: dict[str, list[str]] = {}
    for value_column, prefix, status, lower_is_better in (
        ("pe_ratio", "pe", "pe_status", True),
        ("fcf_yield", "fcf", "fcf_status", False),
    ):
        styles[value_column] = [
            color_screener_valuation(
                row[value_column],
                row[status],
                row[f"{prefix}_current_eligible"],
                row[f"{prefix}_model_reliable"],
                tuple(row[f"{prefix}_{quantile}"] for quantile in BASELINE_QUANTILES),
                lower_is_better=lower_is_better,
            )
            for row in records
        ]
    styler = display_frame.style
    for value_column, cell_styles in styles.items():
        styler = styler.apply(lambda _, cell_styles=cell_styles: cell_styles, subset=[value_column])
    valuation_legend = " · ".join(f"{icon} {label}" for _, icon, label in VALUATION_CLASSES)
    st.dataframe(
        styler,
        hide_index=True,
        selection_mode="multi-row",
        key=widget_key,
        on_select=on_select,
        column_order=columns,
        column_config={
            "name": st.column_config.TextColumn("Name", width="medium"),
            "close": st.column_config.NumberColumn("💶 Price (€)", format="%.2f"),
            "close_fx_reason": st.column_config.TextColumn("EUR price note"),
            "pe_ratio": st.column_config.NumberColumn("💰 P/E", format="%.1f"),
            "median_pe": st.column_config.NumberColumn(
                "💰 Med P/E",
                format="%.1f",
                help="Reliable model-only P50; null when history is insufficient.",
            ),
            "forward_pe": st.column_config.NumberColumn("💰 Fwd P/E", format="%.1f"),
            "fcf_yield": st.column_config.NumberColumn("💰 FCF %", format="%.1f%%"),
            "roce": st.column_config.NumberColumn("💎 ROCE", format="%.1f%%"),
            "ebit_margin": st.column_config.NumberColumn("💎 EBIT %", format="%.1f%%"),
            "revenue_growth_5y_avg": st.column_config.NumberColumn(
                "🚀 5Y Avg Growth",
                format="%.1f%%",
                help=(
                    "Geometric mean of 3–5 contiguous valid positive-revenue annual changes "
                    "ending at the latest report."
                ),
            ),
            "valuation_badge": st.column_config.TextColumn(
                "⏱️ Valuation Class",
                width="small",
                help=f"SMA200 timing: {valuation_legend}",
            ),
        },
    )
    st.caption(
        "Five empirical bands use P20/P35/P65/P80: strong green, soft green, uncolored "
        "neutral corridor, amber, then red for P/E; FCF % is mirrored. No fill also means "
        "Neutral, ineligible, unreliable, tied, or missing data."
    )
    render_screener_legend()
    return key_to_selected_tickers(selection_key, tickers)


def render_selected_details(rows: pl.DataFrame) -> None:
    columns = [
        "ticker",
        "market_cap_EUR",
        "tactical_badge",
        "revenue_growth",
        "total_payout_ratio",
        "cash_conversion_ratio",
        "net_debt_to_ebit",
        "close_30d",
    ]
    display = (
        rows.with_columns(
            pl.col("z_score")
            .map_elements(classify_z_score, return_dtype=pl.String, skip_nulls=False)
            .str.split(" ")
            .list.first()
            .alias("tactical_badge"),
        )
        .select(columns)
        .to_pandas()
    )
    styler = display.style.apply(
        lambda values: values.map(color_total_payout_warning), subset=["total_payout_ratio"]
    ).apply(
        lambda values: values.map(color_cash_conversion_warning), subset=["cash_conversion_ratio"]
    )
    tactical_legend = " · ".join(f"{icon} {label}" for _, icon, label in TACTICAL_CLASSES)
    st.dataframe(
        styler,
        hide_index=True,
        column_order=columns,
        column_config={
            "ticker": st.column_config.TextColumn("Ticker"),
            "market_cap_EUR": st.column_config.NumberColumn(
                "💶 Market Cap (EUR)",
                format="compact",
                help="Latest close times diluted average shares; strict EUR conversion.",
            ),
            "tactical_badge": st.column_config.TextColumn(
                "⏱️ Tactical Class",
                width="small",
                help=f"50-session Z-score: {tactical_legend}",
            ),
            "revenue_growth": st.column_config.NumberColumn(
                "Revenue Growth (YoY)", format="%.1f%%"
            ),
            "close_30d": st.column_config.LineChartColumn(
                "📈 30d (€)", width="medium", color="auto"
            ),
            "total_payout_ratio": st.column_config.NumberColumn(
                "💸 Payout",
                format="%.0f%%",
                help="Unavailable when free cash flow is missing or non-positive.",
            ),
            "cash_conversion_ratio": st.column_config.NumberColumn(
                "💧 Cash Conv.",
                format="%.0f%%",
                help="Free cash flow divided by net income.",
            ),
            "net_debt_to_ebit": st.column_config.NumberColumn(
                "🏰 Debt/EBIT",
                format="%.1fx",
                help="Unavailable when EBIT is missing or non-positive.",
            ),
        },
    )
    statuses = " · ".join(
        f"{ticker}: P/E {pe.title()}, FCF yield {fcf.title()}"
        for ticker, pe, fcf in rows.select("ticker", "pe_status", "fcf_status").iter_rows()
    )
    st.caption(statuses)
    st.caption("Blank financial ratios are unavailable.")


def render_in_depth_performance_charts(
    plot_selection: list[str],
    dashboard_data: MarketDataset,
    plot_height: int = 400,
) -> None:
    """Render in-depth performance charts for selected stocks."""
    prices = dashboard_data.prices
    if "pe_ratio" not in prices.columns:
        prices = prices.with_columns(
            pl.lit(None, dtype=pl.Float64).alias("pe_ratio"),
            pl.lit(None, dtype=pl.Float64).alias("fcf_yield"),
        )
    df_filtered_prices = (
        prices.filter(pl.col("ticker").is_in(plot_selection))
        .sort(["ticker", "date"])
        .join(dashboard_data.metadata.select(["ticker", "name"]), on="ticker", how="left")
        # cap long names
        .with_columns(
            pl.when(pl.col("name").str.len_chars() > 20)
            .then(pl.col("name").str.slice(0, 17) + "...")
            .otherwise(pl.col("name"))
            .alias("name")
        )
    )
    df_filtered_fundamentals = (
        dashboard_data.fundamentals.filter(pl.col("ticker").is_in(plot_selection))
        .sort(["ticker", "date"])
        .join(dashboard_data.metadata.select(["ticker", "name"]), on="ticker", how="left")
        # drop is roce and fcf yield and revenue growth is null at the same time
        .filter(~(pl.col("roce").is_null() & pl.col("revenue_growth").is_null()))
        # cap long names
        .with_columns(
            pl.when(pl.col("name").str.len_chars() > 20)
            .then(pl.col("name").str.slice(0, 17) + "...")
            .otherwise(pl.col("name"))
            .alias("name")
        )
        if not dashboard_data.fundamentals.is_empty()
        else pl.DataFrame(
            schema={
                "date": pl.Date,
                "name": pl.String,
                "roce": pl.Float64,
                "revenue_growth": pl.Float64,
            }
        )
    )

    col1, col2 = st.columns(2)

    with col1:
        fig_pe = px.line(
            df_filtered_prices.drop_nulls(subset=["pe_ratio"]),
            x="date",
            y="pe_ratio",
            color="name",
            title="P/E Ratio",
            color_discrete_sequence=COLOR_SCALE_CONTRAST,
            height=plot_height,
        )
        fig_pe.update_layout(legend=dict(title=""), xaxis_title="Date", yaxis_title="P/E Ratio")
        st.plotly_chart(fig_pe, use_container_width=True)
    with col2:
        fig_roce = px.scatter(
            df_filtered_fundamentals.with_columns(
                (pl.col("roce").round(2) * 100).alias("roce"),
            ),
            x="date",
            y="roce",
            color="name",
            title="ROCE",
            color_discrete_sequence=COLOR_SCALE_CONTRAST,
            height=plot_height,
        )
        fig_roce.update_layout(legend=dict(title=""), xaxis_title="Date", yaxis_title="ROCE (%)")
        # add markers and lines
        # increase marker size
        fig_roce.update_traces(mode="markers+lines", marker=dict(size=12))
        st.plotly_chart(fig_roce, use_container_width=True)

    col3, col4 = st.columns(2)
    with col3:
        fig_fcf = px.line(
            df_filtered_prices.with_columns(
                (pl.col("fcf_yield") * 100).alias("fcf_yield"),
            ),
            x="date",
            y="fcf_yield",
            color="name",
            title="FCF Yield",
            color_discrete_sequence=COLOR_SCALE_CONTRAST,
            height=plot_height,
        )
        fig_fcf.update_layout(
            legend=dict(title=""), xaxis_title="Date", yaxis_title="FCF Yield (%)"
        )
        st.plotly_chart(fig_fcf, use_container_width=True)
    with col4:
        fig_rev = px.scatter(
            df_filtered_fundamentals.drop_nulls(subset=["revenue_growth"]).with_columns(
                (pl.col("revenue_growth") * 100).alias("revenue_growth")
            ),
            x="date",
            y="revenue_growth",
            color="name",
            title="Revenue Growth",
            color_discrete_sequence=COLOR_SCALE_CONTRAST,
            height=plot_height,
        )
        fig_rev.update_layout(
            legend=dict(title=""), xaxis_title="Date", yaxis_title="Revenue Growth (%)"
        )
        fig_rev.update_traces(mode="markers+lines", marker=dict(size=12))
        st.plotly_chart(fig_rev, use_container_width=True)
