"""Stock Detail Page.

Wiring layer for stock-specific analysis with multiple tabs.
Shows valuation, quality, and financial health metrics.
"""

from typing import TYPE_CHECKING, cast

import polars as pl
import streamlit as st

import src.app.views.stock_detail as view
from src.app.logic.common import get_sorted_occurrences
from src.app.logic.data_loader import load_dashboard_data
from src.app.logic.stock_detail import (
    get_model_reference,
    prepare_market_cap_history,
    resolve_price_history_start,
)
from src.app.logic.valuation_scenarios import prepare_valuation_snapshot
from src.app.views.common import (
    portfolio_selection,
    render_empty_state,
    render_sidebar_header,
)
from src.app.views.valuation_scenarios import render_valuation_scenarios
from src.core.domain_models import AssetType
from src.core.etf_loader import ETFLoader
from src.core.stock_data import StockData
from src.core.strategy_engine import StrategyEngine

if TYPE_CHECKING:
    from datetime import date

st.set_page_config(
    page_title="Stock Detail",
    page_icon="🔍",
    layout="wide",
)

render_sidebar_header("Stock Detail", "Deep dive into individual stocks")
dashboard = load_dashboard_data()
dashboard_data = dashboard.data
fx_engine = dashboard.fx_engine

# Closed positions stay in the overview; only open positions are selectable here.
all_active_tickers = sorted({t for tickers in dashboard.open_tickers.values() for t in tickers})
all_sectors = get_sorted_occurrences(dashboard_data.metadata, "sector")
selection_mode = st.sidebar.pills(
    "Selection Mode",
    options=["Portfolio", "Sector"],
    width=300,
    default="Portfolio",
)

if selection_mode == "Portfolio":
    selected_portfolio = portfolio_selection(
        list(dashboard.portfolios.values()),
        allow_none=True,
        on_sidebar=True,
        default_portfolio=dashboard.config.settings.default_portfolio,
    )
    tickers = (
        dashboard.open_tickers[selected_portfolio.name]
        if selected_portfolio
        else all_active_tickers
    )
else:
    selected_sector = st.sidebar.selectbox(
        "Select Sector",
        options=["All Sectors"] + all_sectors,
        index=0,
    )
    if selected_sector == "All Sectors":
        tickers = all_active_tickers
    else:
        tickers = (
            dashboard_data.metadata.filter(pl.col("sector") == selected_sector)
            .select("ticker")
            .to_series()
            .to_list()
        )

if not tickers:
    render_empty_state("No tickers found in dataset")
    st.stop()

selected_ticker = st.sidebar.selectbox(
    "Select Ticker",
    options=sorted(tickers),
    index=0,
)

st.sidebar.divider()
st.sidebar.subheader("Filters")
min_date = dashboard_data.prices.select("date").min().item()
max_date = dashboard_data.prices.select("date").max().item()
date_range = cast(
    "tuple[date, date]",
    st.sidebar.date_input(
        "Date Range",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date,
        key="asset_detail_date_range",
    ),
)

stock_data = StockData.from_dataset(selected_ticker, dashboard_data)
snapshot = prepare_valuation_snapshot(dashboard_data, selected_ticker, fx_engine)
pe_model_reference = get_model_reference(
    dashboard_data.valuation_baselines, selected_ticker, "pe_ratio"
)
fcf_model_reference = get_model_reference(
    dashboard_data.valuation_baselines, selected_ticker, "fcf_yield"
)
strategy_engine = StrategyEngine()
filtered_stock_data = stock_data.filter_date_range(
    start_date=date_range[0],
    end_date=date_range[1],
)

view.render_title_section(
    selected_ticker,
    stock_data.metadata,
    strategy_engine,
    snapshot,
    date_range[1],
)

if filtered_stock_data.is_empty:
    render_empty_state(f"No data available for {selected_ticker} in the selected date range")
else:
    st.subheader("📈 Price History")
    view.render_latest_price_info(filtered_stock_data.prices, fx_engine)

    time_delta_selection = st.pills(
        "Select Time Displayed",
        options=["1M", "3M", "6M", "YTD", "3Y", "5Y", "Max"],
        default="3Y",
        key=f"price_history_lookback_{selected_ticker}",
    )
    use_log_scale = st.toggle(
        "Log scale",
        value=False,
        key=f"price_history_log_scale_{selected_ticker}",
    )
    start_date = resolve_price_history_start(
        time_delta_selection,
        date_range[0],
        date_range[1],
    )
    native_currency = snapshot.currency or "EUR"
    price_tab, market_cap_tab, pe_tab, fcf_tab, analyst_tab = st.tabs(
        ["Price", "Market Cap", "P/E Ratio", "FCF Yield vs. Price", "Analyst Style"]
    )

    with price_tab:
        price_currency = "EUR"
        if native_currency != "EUR":
            price_currency = (
                st.pills(
                    "Price currency",
                    options=["EUR", native_currency],
                    default="EUR",
                    key=f"price_history_currency_{selected_ticker}",
                )
                or "EUR"
            )
        view.render_price_chart(
            filtered_stock_data.prices,
            selected_ticker,
            simple_display_mode=True,
            fx_engine=fx_engine,
            use_euro=price_currency == "EUR",
            start_date=start_date,
            use_log=use_log_scale,
        )

    with market_cap_tab:
        market_cap_currency = "EUR"
        if native_currency != "EUR":
            market_cap_currency = (
                st.pills(
                    "Market Cap currency",
                    options=["EUR", native_currency],
                    default="EUR",
                    key=f"market_cap_currency_{selected_ticker}",
                )
                or "EUR"
            )
        market_cap_history = prepare_market_cap_history(
            filtered_stock_data.prices,
            fx_engine,
            start_date=start_date,
            end_date=date_range[1],
        )
        view.render_market_cap_chart(
            market_cap_history,
            selected_ticker,
            native_currency,
            use_euro=market_cap_currency == "EUR",
            use_log=use_log_scale,
        )

    with pe_tab:
        view.render_pe_ratio_chart(
            filtered_stock_data.prices,
            selected_ticker,
            start_date=start_date,
            model_reference=pe_model_reference,
            use_log=use_log_scale,
        )
    with fcf_tab:
        view.render_fcf_yield_chart(
            filtered_stock_data.prices,
            selected_ticker,
            fx_engine,
            start_date=start_date,
            use_log=use_log_scale,
            model_reference=fcf_model_reference,
        )
    with analyst_tab:
        view.render_price_chart(
            filtered_stock_data.prices,
            selected_ticker,
            simple_display_mode=False,
            fx_engine=fx_engine,
            start_date=start_date,
            use_log=use_log_scale,
        )

    asset_type = stock_data.metadata.get("asset_type")
    if asset_type == AssetType.ETF:
        etf_data = ETFLoader(dashboard.config.settings.etf_config_dir).get(selected_ticker)
        if etf_data is not None:
            view.render_etf_composition_charts(etf_data, strategy_engine)

    if filtered_stock_data.fundamentals.is_empty():
        st.info("No fundamental data available for this ticker")
    else:
        high_tabs = st.tabs(
            [
                "💰 Valuation",
                "💎 Quality",
                "🚀 Growth",
                "🏥 Health",
                "📊 Analyst Metrics",
            ]
        )
        with high_tabs[0]:
            view.render_valuation_data(stock_data, fx_engine, pe_model_reference)
        with high_tabs[1]:
            view.render_quality_data(stock_data, fx_engine)
        with high_tabs[2]:
            view.render_growth_data(stock_data)
        with high_tabs[3]:
            view.render_health_data(stock_data)
        with high_tabs[4]:
            view.render_analyst_metrics(stock_data)
        view.render_fundamentals_reference(stock_data.fundamentals)

st.divider()
st.subheader("💶 Valuation Scenario Calculator")
render_valuation_scenarios(snapshot, surface="asset_detail")
