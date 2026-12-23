"""Streamlit views for screener filters, selection, and financial comparison tables.

Row selection resolves against the current frame, discards out-of-bounds stale indices, and
returns canonical tickers from the selected current rows.
"""

import pandas as pd
import plotly.express as px
import polars as pl
import streamlit as st

from src.app.logic.common import get_strategy_factor_profiles
from src.app.logic.data_loader import DashboardData
from src.app.views.colors import COLOR_SCALE_CONTRAST, COLOR_SCALE_GREEN_RED, Colors
from src.app.views.constants import CURRENCY_SYMBOLS, get_valid_portfolios
from src.app.views.tables import selected_row_indices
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


# Helpers to color cells based on value
def color_pe_rank(val: float) -> str:
    if pd.isna(val):
        return ""
    color = COLOR_SCALE_GREEN_RED[4]
    val = val * 100  # convert to percentage
    if val < 25:
        color = COLOR_SCALE_GREEN_RED[0]  # Green
    elif val < 40:
        color = COLOR_SCALE_GREEN_RED[1]
    elif val < 60:
        color = COLOR_SCALE_GREEN_RED[2]
    elif val < 75:
        color = COLOR_SCALE_GREEN_RED[3]

    return f"background-color: {color}; color: white"


def color_pegy_warning(val: float) -> str:
    """Calm colors for PEGY ratio only warn if over 2.0"""
    if pd.isna(val):
        return ""
    if val <= 1.2:
        return f"background-color: {Colors.light_green}; color: black"
    if val <= 2.5:
        return ""
    else:
        return f"background-color: {Colors.light_red}; color: white"


def color_debt_to_ebit_warning(val: float) -> str:
    """Calm colors for Debt to EBIT only warn if over 5.0"""
    return "" if pd.isna(val) or val <= 3.0 else f"background-color: {Colors.red}; color: white"


def color_data_lag_warning(val: float) -> str:
    # mid warning over 90 days, high warning over 180 days
    if pd.isna(val) or val <= 90:
        return ""
    if val <= 180:
        return f"background-color: {COLOR_SCALE_GREEN_RED[2]}; color: black"
    return f"background-color: {COLOR_SCALE_GREEN_RED[3]}; color: black"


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


def key_to_selected_tickers(
    key_name: str, filtered_metadata: pl.DataFrame, return_all_if_none: bool = True
) -> list[str]:
    valid_rows = selected_row_indices(key_name, len(filtered_metadata))

    selected_tickers = (
        filtered_metadata.select(pl.col("ticker").gather(valid_rows)).to_series().to_list()
    )

    if not selected_tickers and return_all_if_none:
        selected_tickers = filtered_metadata.select(pl.col("ticker")).to_series().to_list()
    return selected_tickers


def render_info_table(filtered_metadata: pl.DataFrame) -> list[str]:
    """Render info table above screener table"""
    tmp_df = filtered_metadata.with_columns(
        pl.col("currency").map_elements(lambda x: CURRENCY_SYMBOLS.get(x, x)).alias("currency"),
    )
    st.dataframe(
        tmp_df,
        column_order=[
            "name",
            "ticker",
            "currency",
            "info",
            "sector",
            "industry",
        ],
        column_config={
            "name": st.column_config.TextColumn("Name", width="medium"),
            "ticker": st.column_config.TextColumn("Ticker", width="small"),
            "currency": st.column_config.TextColumn("Currency", width="small"),
            "info": st.column_config.TextColumn("Info", width="small"),
            "sector": st.column_config.TextColumn("Sector", width="medium"),
            "industry": st.column_config.TextColumn("Industry", width="medium"),
        },
        selection_mode="multi-row",
        key="stock_screener_table",
        on_select="rerun",
        hide_index=True,
        use_container_width=False,
    )
    return key_to_selected_tickers("stock_screener_table", filtered_metadata)


def render_stats_table(df_prices_latest: pl.DataFrame) -> list[str]:
    """Render table with in-depth analysis statistics"""
    df_prices_pandas = df_prices_latest.with_columns(
        # convert percentages
        (pl.col("revenue_growth") * 100).round(2).alias("revenue_growth"),
        (pl.col("fcf_yield") * 100).round(2).alias("fcf_yield"),
        (pl.col("median_fcf_yield") * 100).round(2).alias("median_fcf_yield"),
        (pl.col("ebit_margin") * 100).round(2).alias("ebit_margin"),
        (pl.col("roce") * 100).round(2).alias("roce"),
        (pl.col("total_payout_ratio") * 100).round(1).alias("total_payout_ratio"),
        (pl.col("cash_conversion_ratio") * 100).round(1).alias("cash_conversion_ratio"),
    ).to_pandas()
    styler = (
        df_prices_pandas.style.apply(
            lambda _: df_prices_pandas["pe_rank"].map(color_pe_rank),
            subset=["pe_ratio"],
        )
        .apply(
            lambda _: df_prices_pandas["pegy_ratio"].map(color_pegy_warning),
            subset=["pegy_ratio"],
        )
        .apply(
            lambda _: df_prices_pandas["net_debt_to_ebit"].map(color_debt_to_ebit_warning),
            subset=["net_debt_to_ebit"],
        )
        .apply(
            lambda _: df_prices_pandas["data_lag_days"].map(color_data_lag_warning),
            subset=["data_lag_days"],
        )
        .apply(
            lambda _: df_prices_pandas["total_payout_ratio"].map(color_total_payout_warning),
            subset=["total_payout_ratio"],
        )
        .apply(
            lambda _: df_prices_pandas["cash_conversion_ratio"].map(color_cash_conversion_warning),
            subset=["cash_conversion_ratio"],
        )
    )

    stats_columns = ["name", "close"]
    if df_prices_latest.select(pl.col("close_fx_reason").is_not_null().any()).item():
        stats_columns.append("close_fx_reason")
    stats_columns.extend(
        [
            "data_lag_days",
            "pe_ratio",
            "forward_pe",
            "median_pe",
            "fcf_yield",
            "median_fcf_yield",
            "roce",
            "ebit_margin",
            "total_payout_ratio",
            "cash_conversion_ratio",
            "net_debt_to_ebit",
            "revenue_growth",
            "close_30d",
            "ticker",
        ]
    )
    st.dataframe(
        styler,
        hide_index=True,
        selection_mode="multi-row",
        key="plot_selection_table",
        on_select="rerun",
        column_order=stats_columns,
        column_config={
            "name": st.column_config.TextColumn("Name", width="medium"),
            "ticker": st.column_config.TextColumn("Ticker", width="small"),
            "close_30d": st.column_config.LineChartColumn(
                "📈 30d Price Chart", width="medium", color="auto"
            ),
            "roce": st.column_config.ProgressColumn(
                "💎 ROCE",
                min_value=0,
                max_value=30,
                format="%.0f%%",
                color="auto",
                width="small",
            ),
            "ebit_margin": st.column_config.ProgressColumn(
                "💎 EBIT Margin",
                min_value=0,
                max_value=30,
                format="%.0f%%",
                color="auto",
                width="small",
            ),
            "fcf_yield": st.column_config.NumberColumn("💰 FCF Yield", format="%.1f%%"),
            "median_fcf_yield": st.column_config.NumberColumn(
                "📊 Model Median FCF Yield",
                format="%.1f%%",
                help="Reliable five-year monthly model P50; null when history is insufficient.",
            ),
            "total_payout_ratio": st.column_config.NumberColumn(
                "💸 Total Payout",
                format="%.0f%%",
                help="Total shareholder payout (Dividends + Buybacks) as % of Free Cash Flow.",
            ),
            "cash_conversion_ratio": st.column_config.NumberColumn(
                "💧 Cash Conv.",
                format="%.0f%%",
                help="Free Cash Flow / Net Income. Higher indicates stronger earnings quality.",
            ),
            "net_debt_to_ebit": st.column_config.NumberColumn("🏥 Debt/EBIT", format="%.1f"),
            "pe_ratio": st.column_config.NumberColumn("💰 P/E Ratio", format="%.1f"),
            "pegy_ratio": st.column_config.NumberColumn("💰 PEGY Ratio", format="%.1f"),
            "forward_pe": st.column_config.NumberColumn("💰 Fwd P/E", format="%.1f"),
            "peg_ratio": st.column_config.NumberColumn("💰 PEG Ratio", format="%.1f"),
            "median_pe": st.column_config.NumberColumn(
                "📊 Model Median P/E",
                format="%.1f",
                help="Reliable five-year monthly model P50; null when history is insufficient.",
            ),
            "close": st.column_config.NumberColumn("💶 Price (EUR)", format="%.2f"),
            "close_fx_reason": st.column_config.TextColumn("EUR FX status"),
            "revenue_growth": st.column_config.NumberColumn("🚀 Revenue Growth", format="%.0f%%"),
            "data_lag_days": st.column_config.NumberColumn(
                "⏱ Data Lag",
                format="%d",
                width="small",
            ),
        },
    )
    return key_to_selected_tickers(
        "plot_selection_table", df_prices_latest, return_all_if_none=False
    )


def render_in_depth_performance_charts(
    plot_selection: list[str],
    dashboard_data: DashboardData,
    plot_height: int = 400,
) -> None:
    """Render in-depth performance charts for selected stocks."""
    df_filtered_prices = (
        dashboard_data.prices.filter(pl.col("ticker").is_in(plot_selection))
        .sort(["ticker", "date"])
        .join(dashboard_data.metadata.select(["ticker", "name"]), on="ticker", how="left")
        .drop_nulls(subset=["pe_ratio"])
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
    )

    col1, col2 = st.columns(2)

    with col1:
        fig_pe = px.line(
            df_filtered_prices,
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
