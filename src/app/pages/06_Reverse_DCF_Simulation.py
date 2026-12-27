import streamlit as st

import src.app.views.dcf as dcf_view
import src.app.views.entry as view
from src.app.logic.data_loader import load_dashboard_data
from src.app.logic.dcf import prepare_annual_charts
from src.app.views.common import portfolio_filter_multiselect
from src.research import dcf

st.set_page_config(
    page_title="Reverse DCF Simulation",
    page_icon="⚙️",
    layout="wide",
)
st.title("⚙️ Reverse DCF Simulation")

dashboard = load_dashboard_data()
dashboard_data = dashboard.data
portfolio_dict = dashboard.portfolio_tickers
fx_engine = dashboard.fx_engine
filter_portfolios = portfolio_filter_multiselect(
    portfolio_dict, dashboard.config.settings.default_portfolio_filter
)
base_selected_tickers: list[str] | None = None
if filter_portfolios:
    selected_tickers_set = set()
    for pf in filter_portfolios:
        selected_tickers_set.update(portfolio_dict.get(pf, []))
    base_selected_tickers = [str(t) for t in selected_tickers_set]

selected_tickers = view.render_stock_selection(
    dashboard_data,
    base_selected_tickers,
    multi_select=False,
    selection_key="dcf_stock_selection",
)
if selected_tickers:
    ticker = selected_tickers[0]
    dcf_view.display_selection_headline(ticker, dashboard_data.metadata)

    try:
        data = dcf.get_dcf_baseline(dashboard_data, fx_engine, ticker)
    except ValueError as error:
        st.info(str(error))
        st.stop()
    margin_history, cash_conversion = prepare_annual_charts(dashboard_data.fundamentals, ticker)
    dcf_view.display_relevant_data(
        ticker, dashboard_data, data, fx_engine, margin_history, cash_conversion
    )

    tab1, tab2 = st.tabs(["Single Scenario", "Scenario A vs. B"])
    with tab1:
        input_col, result_col = st.columns([3, 2])
        with input_col:
            inputs = dcf_view.display_input_form(data, key_prefix=f"single_{ticker}")
        (single,) = dcf.run_dcf_scenarios(
            data, fx_engine, [dcf.NamedDcfScenario("Single Scenario", inputs)]
        )
        with result_col:
            dcf_view.display_dcf_result(single, data)
            dcf_view.display_terminal_pe_check(single.result, data)
        dcf_view.display_value_distribution(data, inputs, single.result.tv_share)
        dcf_view.display_json_export(data, inputs, single.result)
    with tab2:
        dcf_view.display_scenario_copy_controls(ticker)
        scenario_a_col, scenario_b_col = st.columns(2)
        with scenario_a_col:
            inputs_a = dcf_view.display_input_form(
                data, key_prefix=f"scenario_a_{ticker}", heading="Scenario A Inputs"
            )
        with scenario_b_col:
            inputs_b = dcf_view.display_input_form(
                data, key_prefix=f"scenario_b_{ticker}", heading="Scenario B Inputs"
            )
        result_a, result_b = dcf.run_dcf_scenarios(
            data,
            fx_engine,
            [
                dcf.NamedDcfScenario("Scenario A", inputs_a),
                dcf.NamedDcfScenario("Scenario B", inputs_b),
            ],
        )
        dcf_view.display_scenario_comparison([result_a, result_b], data)
        dcf_view.display_scenario_json_export(
            data, inputs_a, result_a.result, inputs_b, result_b.result
        )
