"""Quality Core Dashboard - Main Entry Point.

Welcome page for the Streamlit application.
Navigate to specific pages using the sidebar.
"""

import polars as pl
import streamlit as st
from loguru import logger

from src.analysis.portfolio import PortfolioEngine
from src.app.logic.data_loader import load_dashboard_data
from src.app.logic.startpage import (
    calculate_multiple_portfolio_metrics,
    prepare_recent_reports,
    prepare_startpage_watchlist,
)
from src.app.logic.valuation_scenarios import prepare_valuation_snapshots
from src.app.views.startpage import (
    render_portfolio_overview_table,
    render_recent_reports_section,
    render_stocks_to_watch_table,
)
from src.config.models import PortfolioType
from src.core.etf_loader import ETFLoader

st.set_page_config(
    page_title="Quality Core Dashboard",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Header
st.title("📈 Quality Core Dashboard")
st.divider()

dashboard = load_dashboard_data()
data = dashboard.data


try:
    tnx_data = data.prices.filter(pl.col("ticker") == "^TNX").sort("date").tail(1)
    treasury_yield = None if tnx_data.is_empty() else tnx_data.select(pl.col("close")).item()
except Exception as e:
    logger.error(f"Error fetching treasury yield: {e}", exc_info=True)
    treasury_yield = None

relevant_portfolios = [
    portfolio
    for portfolio in dashboard.portfolios.values()
    if portfolio.type in (PortfolioType.ABSOLUTE, PortfolioType.TRANSACTIONAL)
]
etf_loader = ETFLoader(dashboard.config.settings.etf_config_dir)
df_portfolio = calculate_multiple_portfolio_metrics(
    data,
    relevant_portfolios,
    dashboard.fx_engine,
    PortfolioEngine(),
    etf_loader.get_all_sectors(),
    etf_loader.get_all_countries(),
)

watchlist_tickers = dashboard.landing_config.watchlist_tickers
reports = prepare_recent_reports(data, watchlist_tickers)

overview_header, treasury_column = st.columns([3, 1])
with overview_header:
    st.header("📁 Portfolio Overview")
with treasury_column:
    treasury_label = f"{treasury_yield:.1f}%" if treasury_yield is not None else "N/A"
    st.metric(label="📊 Current 10Y Treasury Yield", value=treasury_label)
render_portfolio_overview_table(df_portfolio)

st.header("📅 Recent Earnings")
render_recent_reports_section(reports)

watchlist = prepare_startpage_watchlist(data, dashboard.fx_engine, watchlist_tickers)
valuation_snapshots = prepare_valuation_snapshots(data, dashboard.fx_engine, watchlist_tickers)
st.header("📋 Stocks to Watch")
render_stocks_to_watch_table(watchlist, valuation_snapshots)
