import streamlit as st

import src.app.logic.dcf as logic
import src.app.views.dcf as dcf_view
import src.app.views.entry as view
from src.app.logic.data_loader import get_app_config, load_all_stock_data
from src.app.views.common import portfolio_filter_multiselect

st.set_page_config(
    page_title="Reverse DCF Simulation",
    page_icon="⚙️",
    layout="wide",
)
st.title("⚙️ Reverse DCF Simulation")

dashboard_data, portfolio_dict, fx_engine = load_all_stock_data()
filter_portfolios = portfolio_filter_multiselect(
    portfolio_dict, get_app_config().settings.default_portfolio_filter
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

    data = logic.extract_data(ticker, dashboard_data)
    dcf_view.display_relevant_data(ticker, dashboard_data, data, fx_engine)

    tab1, tab2, tab3 = st.tabs(["Single Scenario", "Sensitivity Matrix", "Scenario A vs. B"])
    with tab1:
        input_col, result_col = st.columns([3, 2])
        with input_col:
            inputs = dcf_view.display_input_form(data, key_prefix=f"single_{ticker}")
        result = logic.run_dcf_simulation(data, inputs)
        with result_col:
            dcf_view.display_dcf_result(result, data, fx_engine)
            dcf_view.display_terminal_pe_check(result, data)
        dcf_view.display_value_distribution(data, inputs, result.tv_share)
        dcf_view.display_json_export(data, inputs, result)
    with tab2:
        s1, s2, remaining_inputs = dcf_view.display_sensitivity_analysis_input(data)
        df_scenarios = logic.run_sensitivity_analysis(
            data,
            base_inputs=remaining_inputs,
            s1=s1,
            s2=s2,
        )

        dcf_view.display_dcf_matrix(
            df_scenarios,
            scenario_row=s1,
            scenario_col=s2,
        )
    with tab3:
        scenario_a_col, scenario_b_col = st.columns(2)
        with scenario_a_col:
            inputs_a = dcf_view.display_input_form(
                data, key_prefix=f"scenario_a_{ticker}", heading="Scenario A Inputs"
            )
        with scenario_b_col:
            inputs_b = dcf_view.display_input_form(
                data, key_prefix=f"scenario_b_{ticker}", heading="Scenario B Inputs"
            )
        result_a = logic.run_dcf_simulation(data, inputs_a)
        result_b = logic.run_dcf_simulation(data, inputs_b)
        dcf_view.display_scenario_comparison(result_a, result_b, data, fx_engine)
