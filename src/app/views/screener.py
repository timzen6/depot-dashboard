"""Compact Screener tables with financial details disclosed on selection.

Timing badges use the same classes as the Entry overview.
"""

import pandas as pd
import plotly.express as px
import polars as pl
import streamlit as st

from src.app.logic.common import get_strategy_factor_profiles
from src.app.logic.data_loader import DashboardData
from src.app.logic.entry import (
    TACTICAL_CLASSES,
    VALUATION_CLASSES,
    classify_percentile,
    classify_z_score,
)
from src.app.views.colors import COLOR_SCALE_CONTRAST, Colors
from src.app.views.constants import get_valid_portfolios
from src.app.views.tables import (
    key_to_selected_tickers,
    prepare_ticker_selection,
    style_valuation_cells,
)
from src.core.strategy_engine import StrategyEngine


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


def render_stats_table(df_prices_latest: pl.DataFrame) -> list[str]:
    """Compare valuations and timing before revealing the selected financial details."""
    selection_key = "plot_selection_table"
    tickers = df_prices_latest["ticker"].to_list()
    widget_key, on_select = prepare_ticker_selection(selection_key, tickers)
    columns = [
        "name",
        "close",
        "pe_ratio",
        "fcf_yield",
        "roce",
        "valuation_badge",
        "tactical_badge",
    ]
    if df_prices_latest["close_fx_reason"].is_not_null().any():
        columns.insert(2, "close_fx_reason")
    display = df_prices_latest.with_columns(
        pl.col("valuation_rank")
        .map_elements(classify_percentile, return_dtype=pl.String, skip_nulls=False)
        .str.split(" ")
        .list.first()
        .alias("valuation_badge"),
        pl.col("z_score")
        .map_elements(classify_z_score, return_dtype=pl.String, skip_nulls=False)
        .str.split(" ")
        .list.first()
        .alias("tactical_badge"),
    )
    styler = style_valuation_cells(
        display.select(*columns, "pe_status", "fcf_status").to_pandas(),
        {"pe_ratio": "pe_status", "fcf_yield": "fcf_status"},
        columns,
    )
    valuation_legend = " · ".join(f"{icon} {label}" for _, icon, label in VALUATION_CLASSES)
    tactical_legend = " · ".join(f"{icon} {label}" for _, icon, label in TACTICAL_CLASSES)
    st.dataframe(
        styler,
        hide_index=True,
        selection_mode="multi-row",
        key=widget_key,
        on_select=on_select,
        column_order=columns,
        column_config={
            "name": st.column_config.TextColumn("Name", width="medium"),
            "close": st.column_config.NumberColumn("Price (€)", format="%.2f"),
            "close_fx_reason": st.column_config.TextColumn("EUR price note"),
            "pe_ratio": st.column_config.NumberColumn("P/E", format="%.1f"),
            "fcf_yield": st.column_config.NumberColumn("FCF Yield", format="%.1f%%"),
            "roce": st.column_config.NumberColumn("ROCE", format="%.1f%%"),
            "valuation_badge": st.column_config.TextColumn(
                "Valuation Class", width="small", help=f"SMA200 timing: {valuation_legend}"
            ),
            "tactical_badge": st.column_config.TextColumn(
                "Tactical Class", width="small", help=f"50-session Z-score: {tactical_legend}"
            ),
        },
    )
    st.caption("P/E and FCF yield: green = Good; red = Outside; no fill = Fair or Neutral.")
    with st.expander("Timing badge legend"):
        st.markdown(f"**Valuation Class (SMA200):** {valuation_legend}")
        st.markdown(f"**Tactical Class (50-session Z-score):** {tactical_legend}")
        st.caption("— = unavailable. Both classes use local prices.")
    return key_to_selected_tickers(selection_key, tickers)


def render_selected_details(rows: pl.DataFrame) -> None:
    columns = [
        "ticker",
        "total_payout_ratio",
        "cash_conversion_ratio",
        "net_debt_to_ebit",
        "close_30d",
    ]
    display = rows.select(columns).to_pandas()
    styler = display.style.apply(
        lambda values: values.map(color_total_payout_warning), subset=["total_payout_ratio"]
    ).apply(
        lambda values: values.map(color_cash_conversion_warning), subset=["cash_conversion_ratio"]
    )
    st.dataframe(
        styler,
        hide_index=True,
        column_config={
            "ticker": st.column_config.TextColumn("Ticker"),
            "close_30d": st.column_config.LineChartColumn(
                "30-session price (€)", width="medium", color="auto"
            ),
            "total_payout_ratio": st.column_config.NumberColumn(
                "Total Payout / FCF",
                format="%.0f%%",
                help="Unavailable when free cash flow is missing or non-positive.",
            ),
            "cash_conversion_ratio": st.column_config.NumberColumn(
                "Cash Conversion",
                format="%.0f%%",
                help="Free cash flow divided by net income.",
            ),
            "net_debt_to_ebit": st.column_config.NumberColumn(
                "Net Debt / EBIT",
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
    dashboard_data: DashboardData,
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
