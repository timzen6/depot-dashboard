"""Portfolio Overview Page.

Wiring layer connecting overview logic and views.
Shows portfolio performance and current positions.
"""

import polars as pl
import streamlit as st
from loguru import logger

from src.analysis.fx import FXEngine
from src.analysis.portfolio import PortfolioEngine
from src.app.logic.data_loader import GlobalDataLoader
from src.app.logic.etf import calculate_etf_weighted_exposure
from src.app.logic.overview import get_market_snapshot
from src.app.logic.portfolio import (
    get_portfolio_kpis,
    get_portfolio_performance,
)
from src.app.views.common import (
    portfolio_selection,
    render_empty_state,
    render_kpi_cards,
    render_sidebar_header,
)
from src.app.views.overview import (
    render_market_snapshot_tables,
    render_portfolio_chart,
    render_portfolio_composition_chart,
    render_positions_table,
    render_stock_composition_chart,
    render_strategy_factor_table,
)
from src.core.domain_models import AssetType
from src.core.etf_loader import ETFLoader
from src.core.strategy_engine import StrategyEngine

# Page config
st.set_page_config(
    page_title="Portfolio Overview",
    page_icon="📊",
    layout="wide",
)

# Sidebar
render_sidebar_header("Portfolio Overview", "Select a portfolio to analyze")

# Load data
try:
    loader = GlobalDataLoader()
    data = loader.load_data()
    df_prices = data.prices
    df_fund = data.fundamentals
except Exception as e:
    st.error(f"Failed to load data: {e}")
    logger.error(f"Data loading error: {e}", exc_info=True)
    raise e

portfolios = loader.load_portfolios()


fx_engine = FXEngine(df_prices=df_prices, target_currency="EUR")
strategy_engine = StrategyEngine()
portfolio_engine = PortfolioEngine()
etf_loader = ETFLoader(loader.config.settings.etf_config_dir)

if not portfolios:
    render_empty_state("No portfolios configured. Please add portfolios to portfolios.yaml")
    st.stop()

selected_portfolio = portfolio_selection(
    portfolios=list(portfolios.values()),
    on_sidebar=True,
    default_index=0,
    default_portfolio=loader.config.settings.default_portfolio,
)
if selected_portfolio is None:
    st.error("No portfolio selected")
    st.stop()

assert selected_portfolio is not None  # Type narrowing for mypy

st.sidebar.info(
    f"**Type:** {selected_portfolio.type.value.title()}\n\n"
    f"**Positions:** {len(selected_portfolio.positions)}\n\n"
    f"**Start Date:** {selected_portfolio.start_date or 'N/A'}"
)

# Main content
st.title(f"📊 {selected_portfolio.ui_name}")

try:
    # Get portfolio performance
    df_history = (
        get_portfolio_performance(selected_portfolio, df_prices, fx_engine, portfolio_engine)
        .join(data.metadata, on="ticker", how="left")
        .with_columns(
            pl.col("sector").fill_null("Other"),
            pl.col("country").fill_null("Other"),
        )
    )

    if df_history.is_empty():
        render_empty_state(
            f"No price data available for {selected_portfolio.ui_name} positions",
            icon="⚠️",
        )
        st.stop()

    # Calculate KPIs
    kpis = get_portfolio_kpis(df_history)

    # Render KPIs
    render_kpi_cards(kpis)

    df_latest = df_history.sort(["ticker", "date"]).group_by("ticker").last()

    etf_cols = [
        "ticker",
        "position_value_EUR",
        "group",
        "category",
        "weight",
        "weighted_value_EUR",
    ]

    etf_sectors = calculate_etf_weighted_exposure(
        df_latest,
        etf_loader.get_all_sectors(),
    ).select(etf_cols)

    etf_countries = calculate_etf_weighted_exposure(
        df_latest,
        etf_loader.get_all_countries(),
    ).select(etf_cols)

    st.divider()

    tab1, tab2 = st.tabs(["Complete Portfolio", "Stock Breakdown"])
    # Portfolio chart and composition
    with tab1:
        col1, col2 = st.columns([1, 1])
        with col1:
            render_portfolio_chart(df_history, key="portfolio_chart_all", group_column="asset_type")

        with col2:
            try:
                render_portfolio_composition_chart(
                    df_latest,
                    etf_sectors,
                    etf_countries,
                    strategy_engine,
                )
            except Exception as e:
                st.error(f"Error rendering composition chart: {e}")
                logger.error(f"Composition chart error: {e}", exc_info=True)
    with tab2:
        df_history_stock = df_history.filter(pl.col("asset_type") == AssetType.STOCK)
        df_latest_stock = df_latest.filter(pl.col("asset_type") == AssetType.STOCK)
        col1, col2 = st.columns([1, 1])
        with col1:
            render_portfolio_chart(
                df_history_stock, key="portfolio_chart_stocks", group_column="group"
            )
        with col2:
            render_stock_composition_chart(df_latest_stock, strategy_engine)

    st.divider()

    render_positions_table(df_latest, selected_portfolio.display_name or selected_portfolio.name)
    # Market snapshot & factor profiles: open positions only (charts above keep the
    # full history incl. closed positions for performance/PnL)
    open_tickers = portfolio_engine.get_open_tickers(selected_portfolio, df_prices)
    snapshot = get_market_snapshot(data, fx_engine, open_tickers)

    st.subheader("📋 Market Fundamentals")
    render_market_snapshot_tables(snapshot)
    render_strategy_factor_table(snapshot, strategy_engine)

except Exception as e:
    st.error(f"Error calculating portfolio performance: {e}")
    logger.error(f"Portfolio calculation error: {e}", exc_info=True)
    raise e
