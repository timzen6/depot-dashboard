"""Quality Core Dashboard - Main Entry Point.

Welcome page for the Streamlit application.
Navigate to specific pages using the sidebar.
"""

import polars as pl
import streamlit as st
from loguru import logger

from src.analysis.portfolio import PortfolioEngine
from src.app.logic.data_loader import GlobalDataLoader, load_all_stock_data
from src.app.logic.startpage import (
    calculate_multiple_portfolio_metrics,
    prepare_recent_reports,
    prepare_startpage_watchlist,
)
from src.app.views.startpage import (
    render_portfolio_overview_table,
    render_recent_reports_section,
    render_stocks_to_watch_table,
)
from src.config.landing_page import load_landing_page_config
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

try:
    loader = GlobalDataLoader()
    data = loader.load_data()
except Exception as e:
    st.error(f"Failed to load data: {e}")
    logger.error(f"Data loading error: {e}", exc_info=True)
    raise e

etf_loader = ETFLoader(loader.config.settings.etf_config_dir)
data, _, fx_engine = load_all_stock_data()
portfolios_config = loader.load_portfolios()

landing_config = load_landing_page_config()
if landing_config.has_legacy_alerts:
    st.warning("Legacy threshold alerts and price alarms are ignored.")
portfolio_engine = PortfolioEngine()


try:
    tnx_data = data.prices.filter(pl.col("ticker") == "^TNX").sort("date").tail(1)
    if tnx_data.is_empty():
        treasury_yield = None
    else:
        treasury_yield = tnx_data.select(pl.col("close")).item()
except Exception as e:
    logger.error(f"Error fetching treasury yield: {e}", exc_info=True)
    treasury_yield = None

if portfolios_config is None:
    relevant_portfolios = {}
else:
    relevant_portfolios = {
        k: v
        for k, v in portfolios_config.items()
        if (v is not None) and (v.type in (PortfolioType.ABSOLUTE, PortfolioType.TRANSACTIONAL))
    }
df_portfolio = calculate_multiple_portfolio_metrics(
    data,
    list(relevant_portfolios.values()),
    fx_engine,
    portfolio_engine,
    etf_loader,
)

watchlist_tickers = landing_config.watchlist_tickers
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

watchlist = prepare_startpage_watchlist(data, fx_engine, watchlist_tickers)
st.header("📋 Stocks to Watch")
render_stocks_to_watch_table(watchlist)
