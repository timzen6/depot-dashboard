import polars as pl
import streamlit as st

import src.app.logic.llm_context as logic
import src.app.views.entry as view
from src.app.logic.data_loader import load_dashboard_data
from src.app.views.common import portfolio_filter_multiselect
from src.core.domain_models import AssetType

st.set_page_config(
    page_title="LLM Context Export",
    page_icon="🤖",
    layout="wide",
)
st.title("🤖 LLM Context Export")

dashboard = load_dashboard_data()
dashboard_data = dashboard.data
portfolio_dict = dashboard.portfolio_tickers
filter_portfolios = portfolio_filter_multiselect(
    portfolio_dict, dashboard.config.settings.default_portfolio_filter
)
base_selected_tickers: list[str] | None = None
if filter_portfolios:
    selected_tickers_set = set()
    for pf in filter_portfolios:
        selected_tickers_set.update(portfolio_dict.get(pf, []))
    base_selected_tickers = [str(t) for t in selected_tickers_set]


st.subheader("1️⃣ Select Tickers")
select_complete = st.toggle(
    "Select all tickers from the filtered portfolios",
    value=True,
)
if select_complete and base_selected_tickers is not None:
    selected_tickers = base_selected_tickers
else:
    selected_tickers = view.render_stock_selection(
        dashboard_data,
        base_selected_tickers,
        selection_key="llm_stock_selection",
    )

st.subheader("2️⃣ Select Info to Include")
info_options = [
    "Strategy Context",
    "Metadata",
    "Price History",
    "Valuations",
    "Fundamentals",
    "Timing Data",
]
selected_info = st.multiselect(
    "Select the types of information to include in the export:",
    options=info_options,
    default=info_options,
)

# For stock analysis ETF are excluded
selected_stock_tickers = (
    dashboard_data.metadata.filter(
        pl.col("ticker").is_in(selected_tickers) & (pl.col("asset_type") == AssetType.STOCK.value)
    )
    .get_column("ticker")
    .to_list()
)

data_dict = logic.build_llm_export(
    dashboard_data, dashboard.fx_engine, selected_stock_tickers, selected_info
)

st.subheader("3️⃣ Export Data as JSON")
st.info(f"Number of tokens (approx.): {len(str(data_dict)) // 4}")
st.json(data_dict)
