import polars as pl
import streamlit as st

import src.app.logic.entry as logic
import src.app.views.entry as view
from src.app.logic.data_loader import load_dashboard_data, load_latest_timing

# --- CONFIG ---
st.set_page_config(
    page_title="Entry Level Analysis",
    page_icon="🚪",
    layout="wide",
)

st.title("🚪 Entry Level Analysis")

dashboard = load_dashboard_data()
dashboard_data = dashboard.data
fx_engine = dashboard.fx_engine
cutoff_date, window_days, portfolio_tickers = view.render_sidebar_selection(
    dashboard_data,
    dashboard.portfolio_tickers,
    default_portfolios=dashboard.config.settings.default_portfolio_filter,
)

show_in_eur = st.toggle(
    "Show prices in EUR (off = native currency)",
    value=True,
    help=(
        "Only monetary displays change. Timing signals and historical limit discounts "
        "always use local split-adjusted prices."
    ),
)

st.subheader("1️⃣ Select Tickers")
latest_price_display = logic.prepare_latest_price_display(
    dashboard_data.prices,
    fx_engine,
    show_in_eur,
)
selected_tickers = view.render_stock_selection(
    dashboard_data,
    portfolio_tickers,
    latest_prices=latest_price_display,
)
if not selected_tickers:
    st.info("Please select at least one ticker from the table above.")
    st.stop()

# --- ENGINE: DATA PROCESSING ---

selected_price_data = logic.calculate_volatility_metrics(
    df_prices=dashboard_data.prices,
    window_days=window_days,
    selected_tickers=selected_tickers,
)
if selected_price_data.is_empty():
    st.info("No price data available for the selected ticker(s).")
    st.stop()
if show_in_eur:
    selected_price_data = fx_engine.convert_multiple_to_target(
        selected_price_data,
        amount_cols=["close", "sma_200", "sma_50"],
        source_currency_col="currency",
        strict=True,
    )

latest_timing = load_latest_timing(dashboard_data.load_id, dashboard_data)
df_status, ticker_corridors = logic.prepare_ticker_status(
    latest_timing,
    selected_tickers,
    latest_price_display,
)

st.subheader("2️⃣ Tactical & Strategic Status Overview")
if not df_status.is_empty():
    view.render_tactic_strategic_overview_table(df_status)

selected_price_data = selected_price_data.filter(pl.col("date") >= cutoff_date)
st.subheader("3️⃣ Charts: Trend & Deviation")
chart_view_toggle = st.toggle(
    "View Comprehensive Trend Analysis Charts",
    value=False,
)

if chart_view_toggle:
    view.render_trend_analysis_charts(
        selected_price_data,
        selected_tickers,
        ticker_corridors,
        show_in_eur=show_in_eur,
    )

st.divider()
st.subheader("🎯 Recommended Limit Orders")

with st.expander("ℹ️ How to read these recommendations?", expanded=True):
    st.markdown(
        f"""
        These limits are based on **historical fill probability** over the selected timeframe.

        Currently selected: **Last {window_days} days**

        * 🛡️ **Safe (90% Prob):** Historically,
        this discount level was reached in **90%** of all weeks/months.
            *Use this if you want to ensure entry.*
        * ⚖️ **Balanced (50% Prob):** The median discount. A "coin flip" chance of getting filled.
        * 💰 **Aggressive (25% Prob):** A larger discount that only happens in volatile weeks.
            *Use this for speculative bids or if Valuation Rank is very high.*
        """
    )

df_limits = logic.calculate_limit_recommendation_data(
    selected_price_data=selected_price_data,
    df_status=df_status,
    selected_tickers=selected_tickers,
    show_in_eur=show_in_eur,
)
if not df_limits.is_empty():
    df_display = df_limits.to_pandas()
    st.dataframe(
        df_display.style.apply(
            lambda values: values.map(view.highlight_valuation_ranks), subset=["valuation_rank"]
        ),
        use_container_width=True,
        hide_index=True,
        column_order=view.limit_table_column_order(df_limits),
        column_config={
            "ticker": st.column_config.TextColumn("Ticker"),
            "valuation_rank": st.column_config.ProgressColumn(
                "Valuation Rank", format="%.2f", min_value=0, max_value=1
            ),
            "z_score": st.column_config.NumberColumn("Tactical Z", format="%.1f"),
            "sma_50": st.column_config.TextColumn("SMA 50"),
            "current": st.column_config.TextColumn("Current Price"),
            "sma_200": st.column_config.TextColumn("SMA 200"),
            "safe": st.column_config.TextColumn("🛡️ Safe (90%)"),
            "balanced": st.column_config.TextColumn("⚖️ Balanced (50%)"),
            "aggressive": st.column_config.TextColumn("💰 Aggressive (25%)"),
            "fx_reason": st.column_config.TextColumn("EUR FX status"),
        },
    )
else:
    st.warning("Not enough historical data to calculate reliable limits.")
