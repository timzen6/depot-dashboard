import polars as pl
import streamlit as st

from src.app.logic.common import get_sorted_occurrences
from src.app.logic.data_loader import load_dashboard_data, load_screener_snapshot
from src.app.views.constants import assign_info_emojis
from src.app.views.screener import (
    render_factor_overview_chart,
    render_in_depth_performance_charts,
    render_info_table,
    render_selected_details,
    render_sidebar_selection,
    render_stats_table,
)
from src.core.domain_models import AssetType
from src.core.strategy_engine import StrategyEngine

st.set_page_config(
    page_title="Stock Screener",
    page_icon="🚦",
    layout="wide",
)


dashboard = load_dashboard_data()
dashboard_data = dashboard.data
portfolio_dict = dashboard.portfolio_tickers

all_stock_metadata = dashboard_data.metadata.filter(
    pl.col("asset_type") == AssetType.STOCK.value
).pipe(assign_info_emojis, "sector", "country", "asset_type", "name")

all_sectors = get_sorted_occurrences(all_stock_metadata, "sector")
strategy_engine = StrategyEngine()
snapshot = load_screener_snapshot(dashboard_data.load_id, dashboard_data, dashboard.fx_engine)


portfolio_filter, sector_filter = render_sidebar_selection(
    portfolio_dict,
    all_sectors,
    default_portfolios=dashboard.config.settings.default_portfolio_filter,
)

# Apply filters
filtered_metadata = all_stock_metadata

if portfolio_filter:
    selected_tickers = set()
    for pf in portfolio_filter:
        selected_tickers.update(portfolio_dict.get(pf, []))
    filtered_metadata = filtered_metadata.filter(pl.col("ticker").is_in(list(selected_tickers)))

if sector_filter:
    filtered_metadata = filtered_metadata.filter(pl.col("sector").is_in(sector_filter))


@st.fragment()
def render_dashboard_content() -> None:
    st.title("🚦 Stock Screener")
    col1, col2 = st.columns([3, 2])
    with col1:
        st.subheader("Universe")
        selected_tickers = render_info_table(filtered_metadata)
    with col2:
        render_factor_overview_chart(
            selected_tickers,
            filtered_metadata,
            strategy_engine,
        )

    st.subheader("Watchlist Comparison")
    comparison = snapshot.filter(pl.col("ticker").is_in(selected_tickers))
    plot_selection = render_stats_table(comparison)

    if comparison.is_empty():
        st.info("No stocks match the filters.")
    elif not plot_selection:
        st.info("Select comparison rows to show financial details and charts.")
    else:
        st.subheader("Selected Financial Details")
        render_selected_details(comparison.filter(pl.col("ticker").is_in(plot_selection)))
        render_in_depth_performance_charts(plot_selection, dashboard_data)


render_dashboard_content()
