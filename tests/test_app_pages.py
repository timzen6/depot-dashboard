"""Headless integration coverage for the read-only Streamlit core pages.

These tests guard rendering, widgets, negative/missing metrics, and DCF scenario inputs.
They also verify strict FX gaps, independent Scenario A/B state, and EUR/native toggles without
changing timing or limit semantics.
`run_page` is the main entry point; `tests/app_harness.py` supplies isolated synthetic data.
"""

import json
from datetime import date
from pathlib import Path

import pandas as pd
import polars as pl
import pytest
from streamlit.proto.WidgetStates_pb2 import WidgetStates
from streamlit.testing.v1 import AppTest
from streamlit.testing.v1.element_tree import Dataframe

from src.analysis.fx import FXEngine
from src.app.views.tables import valuation_status_style
from src.config.landing_page import LandingPageConfig
from src.config.models import Position
from src.research import dcf as dcf_logic
from tests.app_harness import (  # noqa: F401
    SCREENER_COLUMNS,
    AppHarness,
    app_harness_fixture,
    mock_app_data_fixture,
)

ROOT = Path(__file__).parents[1]
APP_DIR = ROOT / "src" / "app"
WATCHLIST_COLUMNS = [
    "ticker_emoji",
    "name",
    "info",
    "price_eur",
    "pe_ratio",
    "fcf_yield",
    "details",
]


def run_page(
    page: str,
    *,
    selected_stock: str | None = None,
    select_first_watchlist: bool = False,
) -> AppTest:
    at = AppTest.from_file(APP_DIR / page, default_timeout=30)
    if selected_stock is not None:
        key = "dcf_stock_selection" if "Reverse_DCF" in page else "entry_analysis_selection"
        at.session_state[f"{key}_selected_tickers"] = [selected_stock]
    if select_first_watchlist:
        at.session_state["startpage_watchlist_selected_tickers"] = ["TEST"]
    at.run()
    assert_clean(at)
    return at


def assert_clean(at: AppTest) -> None:
    assert not at.exception, [exception.value for exception in at.exception]


def select_dataframe_rows(at: AppTest, table: Dataframe, rows: list[int]) -> None:
    # AppTest doesn't expose dataframe selection; send the browser's widget event.
    states = WidgetStates()
    widget = states.widgets.add(id=table.proto.id)
    widget.string_value = json.dumps({"selection": {"rows": rows, "columns": [], "cells": []}})
    at._run(states)
    assert_clean(at)


def widget_label(widget: object) -> str:
    return str(getattr(widget, "label", ""))


def metric_value(at: AppTest, label: str) -> str:
    return next(metric.value for metric in at.metric if metric.label == label)


def eur_captions(at: AppTest) -> list[str]:
    return [caption.value for caption in at.caption if caption.value.startswith("EUR:")]


def use_single_holding(harness: AppHarness, ticker: str = "TEST") -> None:
    harness.portfolio.positions = [
        position for position in harness.portfolio.positions if position.ticker == ticker
    ]


def status_table(at: AppTest) -> pd.DataFrame:
    return next(
        dataframe.value for dataframe in at.dataframe if "price_currency" in dataframe.value.columns
    )


def limit_table(at: AppTest) -> pd.DataFrame:
    return next(
        dataframe.value
        for dataframe in at.dataframe
        if {"current", "safe"}.issubset(dataframe.value.columns)
    )


def watchlist_element(at: AppTest) -> Dataframe:
    return next(
        dataframe
        for dataframe in at.dataframe
        if {"ticker_emoji", "info", "details"}.issubset(dataframe.value.columns)
    )


def watchlist_table(at: AppTest) -> pd.DataFrame:
    return watchlist_element(at).value


@pytest.mark.parametrize(
    ("page", "expected_title"),
    [
        ("pages/04_Entry_Analysis.py", "Entry Level Analysis"),
        ("pages/06_Reverse_DCF_Simulation.py", "Reverse DCF Simulation"),
    ],
)
def test_entry_and_dcf_initial_render_without_selection(
    mock_app_data: AppHarness,
    page: str,
    expected_title: str,
) -> None:
    at = run_page(page)

    assert any(expected_title in title.value for title in at.title)


def test_startpage_watchlist_valuation_and_dashboard_sections(
    mock_app_data: AppHarness,
) -> None:
    use_single_holding(mock_app_data)
    at = run_page("00_Startpage.py")

    element = watchlist_element(at)
    watch = element.value
    assert list(element.proto.column_order) == WATCHLIST_COLUMNS
    assert list(watch.columns) == WATCHLIST_COLUMNS
    assert watch["name"].tolist() == ["Test Corp"]
    assert watch["ticker_emoji"].tolist() == ["🏢"]
    assert watch["info"].tolist() == ["🇺🇸💻"]
    assert watch["details"].tolist() == [""]
    assert watch["price_eur"].notna().tolist() == [True]
    assert watch["pe_ratio"].tolist() == [24.0]
    assert watch["fcf_yield"].tolist() == [5.0]

    assert all(widget_label(toggle) != "Show All" for toggle in at.toggle)
    headers = {header.value for header in at.header}
    assert {"📁 Portfolio Overview", "📅 Recent Earnings", "📋 Stocks to Watch"}.issubset(headers)
    portfolio = next(
        dataframe.value for dataframe in at.dataframe if "portfolio_name" in dataframe.value.columns
    )
    assert portfolio["portfolio_name"].tolist() == ["Quality Core"]
    assert portfolio["europe_percentage"].tolist() == [0.0]


def test_startpage_zero_usa_exposure(mock_app_data: AppHarness) -> None:
    use_single_holding(mock_app_data, ticker="Z_NEGATIVE")

    at = run_page("00_Startpage.py")

    portfolio = next(
        dataframe.value for dataframe in at.dataframe if "portfolio_name" in dataframe.value.columns
    )
    assert portfolio["usa_percentage"].tolist() == [0.0]
    assert portfolio["europe_percentage"].tolist() == [100.0]


def test_startpage_preserves_configured_order_and_marks_data_gaps(
    mock_app_data: AppHarness,
) -> None:
    mock_app_data.landing_config = LandingPageConfig(
        watchlist_tickers=["Z_NEGATIVE", "MISSING", "TEST"]
    )

    at = run_page("00_Startpage.py")

    assert_clean(at)
    assert not at.warning
    watch = watchlist_table(at)
    assert list(watch.columns) == WATCHLIST_COLUMNS
    assert watch["name"].tolist() == ["Negative Corp", "MISSING", "Test Corp"]
    assert watch["details"].tolist() == ["⚠️", "⚠️", ""]
    assert watch["price_eur"].isna().tolist() == [True, True, False]
    assert watch.iloc[2]["pe_ratio"] == 24.0


def test_startpage_empty_watchlist_keeps_portfolio_and_earnings(
    mock_app_data: AppHarness,
) -> None:
    mock_app_data.landing_config = LandingPageConfig()

    at = run_page("00_Startpage.py")

    assert_clean(at)
    assert not at.warning
    assert any(info.value == "No watchlist tickers configured." for info in at.info)
    assert any("portfolio_name" in dataframe.value.columns for dataframe in at.dataframe)
    assert "📅 Recent Earnings" in {header.value for header in at.header}
    assert all("priority" not in dataframe.value.columns for dataframe in at.dataframe)


def test_actionable_valuation_statuses_have_background_styling() -> None:
    assert valuation_status_style("neutral") == ""
    assert valuation_status_style("fair") == ""
    assert valuation_status_style(None) == ""
    assert valuation_status_style("good") != ""
    assert valuation_status_style("elevated") != ""
    assert valuation_status_style("outside") != ""


def test_watchlist_details_are_hidden_until_a_row_is_selected(
    mock_app_data: AppHarness,
) -> None:
    at = run_page("00_Startpage.py")
    assert any("Quality Core Dashboard" in title.value for title in at.title)
    assert all("pe_model_good" not in dataframe.proto.column_order for dataframe in at.dataframe)

    at.session_state["startpage_watchlist_selected_tickers"] = ["TEST"]
    at.run()

    assert_clean(at)
    details = next(
        dataframe.value for dataframe in at.dataframe if "pe_model_good" in dataframe.value.columns
    )
    assert details["ticker"].tolist() == ["TEST"]
    summaries = [
        dataframe.value
        for dataframe in at.dataframe
        if set(dataframe.value.columns) == {"Field", "Value", "EUR price"}
    ]
    assert len(summaries) == 2
    assert [summary["EUR price"].iloc[0] for summary in summaries] == ["€118.76", "€118.76"]
    assert any("outside" in summary["Value"].tolist() for summary in summaries)
    assert any("good" in summary["Value"].tolist() for summary in summaries)


def test_informational_fcf_notes_do_not_raise_warnings(
    mock_app_data: AppHarness,
) -> None:
    mock_app_data.landing_config = LandingPageConfig(watchlist_tickers=["TEST"])
    schema = mock_app_data.data.valuation_baselines.schema
    rows = mock_app_data.data.valuation_baselines.to_dicts()
    for row in rows:
        if row["ticker"] != "TEST":
            continue
        row["diagnostic_flags"] = (
            []
            if row["metric"] == "pe_ratio"
            else ["annual_fcf_fallback", "mixed_fcf_source_history"]
        )
    mock_app_data.data.valuation_baselines = pl.DataFrame(rows, schema=schema)

    at = run_page("00_Startpage.py")
    assert watchlist_table(at)["details"].tolist() == [""]
    assert not at.warning

    at.session_state["startpage_watchlist_selected_tickers"] = ["TEST"]
    at.run()

    assert_clean(at)
    assert not at.warning
    notes = [caption.value for caption in at.caption if caption.value.startswith("Note:")]
    assert notes == ["Note: annual fcf fallback, mixed fcf source history"]


def test_startpage_shows_curated_and_model_anchors_with_diagnostics(
    mock_app_data: AppHarness,
) -> None:
    mock_app_data.landing_config = LandingPageConfig(watchlist_tickers=["TEST"])
    schema = mock_app_data.data.valuation_baselines.schema
    rows = mock_app_data.data.valuation_baselines.to_dicts()
    pe = next(row for row in rows if row["metric"] == "pe_ratio")
    pe.update(
        {
            "model_good": 18.0,
            "model_fair": 22.0,
            "curated_good": 21.0,
            "curated_fair": 22.0,
            "curated_rationale": "Documented review",
            "curated_review_date": date(2026, 12, 1),
            "curated_expiry_date": date(2027, 12, 31),
            "curated_active": True,
            "good": 21.0,
            "fair": 22.0,
            "anchor_source": "curated",
            "status": "elevated",
            "diagnostic_flags": ["depressed_eps"],
        }
    )
    fcf = next(row for row in rows if row["metric"] == "fcf_yield")
    fcf.update(
        {
            "current_eligible": False,
            "status": "neutral",
            "diagnostic_flags": ["annual_fcf_fallback", "stale_price"],
        }
    )
    mock_app_data.data.valuation_baselines = pl.DataFrame(rows, schema=schema)

    at = run_page("00_Startpage.py", select_first_watchlist=True)

    assert_clean(at)
    watch = watchlist_table(at)
    assert list(watch.columns) == WATCHLIST_COLUMNS
    assert watch["details"].tolist() == ["⚠️"]
    assert watch["pe_ratio"].tolist() == [24.0]
    assert watch["fcf_yield"].tolist() == [5.0]
    summaries = [
        dataframe.value
        for dataframe in at.dataframe
        if set(dataframe.value.columns) == {"Field", "Value", "EUR price"}
    ]
    assert len(summaries) == 2
    assert summaries[0]["Value"].tolist() == ["24.00", "21.00", "22.00", "curated", "elevated"]
    assert summaries[0]["EUR price"].tolist() == ["€118.76", "€103.92", "€108.86", "—", "—"]
    assert summaries[1]["Value"].tolist() == ["5.00%", "4.50%", "4.00%", "model", "neutral"]
    assert summaries[1]["EUR price"].tolist() == ["€118.76", "—", "—", "—", "—"]
    warnings = [warning.value for warning in at.warning]
    assert "depressed eps" in warnings
    assert "stale price" in warnings
    assert all("annual fcf fallback" not in warning for warning in warnings)
    assert any(caption.value == "Note: annual fcf fallback" for caption in at.caption)

    pe_details = next(
        dataframe.value for dataframe in at.dataframe if "pe_model_good" in dataframe.value.columns
    )
    assert pe_details["pe_model_good"].tolist() == [18.0]
    assert pe_details["pe_model_fair"].tolist() == [22.0]
    assert pe_details["pe_curated_good"].tolist() == [21.0]
    assert pe_details["pe_curated_fair"].tolist() == [22.0]
    assert pe_details["pe_curated_rationale"].tolist() == ["Documented review"]


def test_startpage_ticker_selection_and_scenario_state_survive_reorder(
    mock_app_data: AppHarness,
) -> None:
    data = mock_app_data.data
    data.prices = pl.concat(
        [
            data.prices,
            data.prices.filter(pl.col("ticker") == "TEST").with_columns(
                pl.lit("TEST_2").alias("ticker")
            ),
        ]
    )
    data.metadata = pl.concat(
        [
            data.metadata,
            data.metadata.filter(pl.col("ticker") == "TEST").with_columns(
                pl.lit("TEST_2").alias("ticker"),
                pl.lit("Second Corp").alias("short_name"),
                pl.lit("Second Corp").alias("name"),
            ),
        ]
    )
    data.valuation_baselines = pl.concat(
        [
            data.valuation_baselines,
            data.valuation_baselines.with_columns(pl.lit("TEST_2").alias("ticker")),
        ]
    )
    mock_app_data.landing_config = LandingPageConfig(watchlist_tickers=["TEST", "TEST_2"])
    at = run_page("00_Startpage.py")
    select_dataframe_rows(at, watchlist_element(at), [0])

    first_key = "val_scen_startpage_TEST_0_price_eur_value"
    at.number_input(key=first_key).set_value(123.0).run()
    assert_clean(at)
    assert at.number_input(key=first_key).value == 123.0

    mock_app_data.landing_config = LandingPageConfig(watchlist_tickers=["TEST_2", "TEST"])
    at.run()
    assert_clean(at)
    assert at.session_state["startpage_watchlist_selected_tickers"] == ["TEST"]
    assert at.number_input(key=first_key).value == 123.0
    assert any("Test Corp · TEST" in subheader.value for subheader in at.subheader)

    select_dataframe_rows(at, watchlist_element(at), [0])
    second_key = "val_scen_startpage_TEST_2_0_price_eur_value"
    assert at.number_input(key=second_key).value is None
    active_scenario_keys = [
        widget.key for widget in at.number_input if widget.key.startswith("val_scen_startpage_")
    ]
    assert active_scenario_keys
    assert all(key.startswith("val_scen_startpage_TEST_2_") for key in active_scenario_keys)


@pytest.mark.parametrize("include_etf", [False, True], ids=["stocks-only", "etf-without-yaml"])
def test_overview_time_range_control(mock_app_data: AppHarness, include_etf: bool) -> None:
    if include_etf:
        data = mock_app_data.data
        data.prices = pl.concat(
            [
                data.prices,
                data.prices.filter(pl.col("ticker") == "TEST").with_columns(ticker=pl.lit("FUND")),
            ]
        )
        data.metadata = pl.concat(
            [
                data.metadata,
                data.metadata.filter(pl.col("ticker") == "TEST").with_columns(
                    ticker=pl.lit("FUND"),
                    short_name=pl.lit("Test ETF"),
                    asset_type=pl.lit("etf"),
                ),
            ]
        )
        mock_app_data.portfolio.positions.append(Position(ticker="FUND", shares=1.0, group="Core"))

    at = run_page("pages/01_Overview.py")
    if not include_etf:
        assert any("Quality Core" in title.value for title in at.title)
    time_range = at.pills(key="portfolio_chart_all_time_select")

    time_range.set_value("1Y").run()

    assert_clean(at)
    assert not at.error
    assert time_range.value == "1Y"
    assert any(metric.label == "Current Value" for metric in at.metric)
    if include_etf:
        assert any("Unknown" in chart.proto.spec for chart in at.get("plotly_chart"))


def test_overview_groups_only_minor_etf_countries_after_region_mapping(
    mock_app_data: AppHarness,
    tmp_path: Path,
) -> None:
    data = mock_app_data.data
    data.prices = pl.concat(
        [
            data.prices,
            data.prices.filter(pl.col("ticker") == "TEST").with_columns(ticker=pl.lit("FUND")),
        ]
    )
    data.metadata = pl.concat(
        [
            data.metadata,
            data.metadata.filter(pl.col("ticker") == "TEST").with_columns(
                ticker=pl.lit("FUND"),
                short_name=pl.lit("Test ETF"),
                asset_type=pl.lit("etf"),
            ),
        ]
    )
    mock_app_data.portfolio.positions = [
        Position(ticker="TEST", shares=2.0, group="Core"),
        Position(ticker="FUND", shares=1.0, group="Core"),
    ]
    mock_app_data.config.settings.etf_config_dir = tmp_path
    tmp_path.joinpath("fund.yaml").write_text(
        """FUND:
  name: Test ETF
  weight_format: percent
  sectors:
    Technology: 100
  countries:
    United States: 13
    Canada: 12
    France: 11
    United Kingdom: 10
    Italy: 9
    Spain: 8
    China: 7
    Japan: 6
    India: 5
    Australia: 4
    Brazil: 3
    Netherlands: 2
    Germany: 1
""",
        encoding="utf-8",
    )

    at = run_page("pages/01_Overview.py")

    assert not at.error
    specs = [json.loads(chart.proto.spec) for chart in at.get("plotly_chart")]
    assert all(
        "Germany" not in label
        for spec in specs
        for trace in spec.get("data", [])
        for label in trace.get("labels", [])
    )
    assert any(
        trace.get("type") == "sunburst"
        and "Other" in trace.get("labels", [])
        and trace.get("parents", [])[trace["labels"].index("Other")] == "Europe"
        for spec in specs
        for trace in spec.get("data", [])
    )


def test_asset_detail_negative_missing_metrics_and_native_prices(
    mock_app_data: AppHarness,
) -> None:
    at = run_page("pages/02_Asset_Detail.py")
    assert any("TEST - Test Corp" in title.value for title in at.title)
    headers = {subheader.value for subheader in at.subheader}
    metrics = {metric.label: metric.value for metric in at.metric}
    assert metrics["Model Median P/E"] == "20.0x"
    assert metrics["5Y Avg Revenue Growth"] == "10.00%"
    assert "Market Cap (EUR)" in metrics
    assert "Current Fair Value" not in metrics
    assert {
        "💰 Valuation Metrics",
        "💎 Quality Metrics",
        "🚀 Growth Metrics",
        "🏥 Health Metrics",
        "📊 Analyst Estimates: Forward Looking",
    }.issubset(headers)

    ticker_select = next(
        selectbox for selectbox in at.selectbox if widget_label(selectbox) == "Select Ticker"
    )

    ticker_select.select("Z_NEGATIVE").run()

    assert_clean(at)
    assert "Z_NEGATIVE" in at.title[0].value
    latest_close = next(metric for metric in at.metric if metric.label == "Latest Close (EUR)")
    assert latest_close.value == "N/A"
    assert metric_value(at, "Market Cap (EUR)") == "N/A"
    assert any("Latest Close (native)" in caption.value for caption in at.caption)
    assert any("No fundamental data available" in info.value for info in at.info)


def test_asset_detail_history_controls_and_deduplicated_valuation_cards(
    mock_app_data: AppHarness,
) -> None:
    at = run_page("pages/02_Asset_Detail.py")

    assert metric_value(at, "Current P/E") == "24.0×"
    tabs = {tab.label: tab for tab in at.tabs}
    valuation_labels = {metric.label for metric in tabs["💰 Valuation"].metric}
    assert "Current P/E Ratio" not in valuation_labels
    assert "Current FCF Yield" not in valuation_labels
    assert {"Price", "Market Cap"}.issubset(tabs)
    assert at.pills(key="price_history_lookback_TEST").value == "3Y"
    assert at.pills(key="market_cap_currency_TEST").value == "EUR"

    at.toggle(key="price_history_log_scale_TEST").set_value(True).run()
    assert_clean(at)
    tabs = {tab.label: tab for tab in at.tabs}
    for label in ("Price", "Market Cap"):
        specs = [json.loads(chart.proto.spec) for chart in tabs[label].get("plotly_chart")]
        assert any(spec["layout"].get("yaxis", {}).get("type") == "log" for spec in specs)

    at.pills(key="market_cap_currency_TEST").set_value("USD").run()
    assert_clean(at)
    market_cap_tab = next(tab for tab in at.tabs if tab.label == "Market Cap")
    market_cap_spec = json.loads(market_cap_tab.get("plotly_chart")[0].proto.spec)
    assert "(USD)" in market_cap_spec["layout"]["title"]["text"]


def test_scenario_count_pills_cover_one_to_three_with_one_as_default(
    mock_app_data: AppHarness,
) -> None:
    at = run_page("pages/02_Asset_Detail.py")
    count_key = "val_scen_asset_detail_TEST_count"
    input_prefix = "val_scen_asset_detail_TEST_"

    def visible_slots() -> set[int]:
        return {
            int(widget.key[len(input_prefix) :].split("_", 1)[0])
            for widget in at.number_input
            if widget.key.startswith(input_prefix) and widget.key.endswith("_price_eur_value")
        }

    assert at.pills(key=count_key).value == 1
    assert visible_slots() == {0}
    assert any("not a fair-value forecast" in caption.value for caption in at.caption)

    for count in (3, 2, 1):
        at.pills(key=count_key).set_value(count).run()
        assert_clean(at)
        assert visible_slots() == set(range(count))


def test_asset_detail_scenario_survives_empty_history_and_marks_snapshot_date(
    mock_app_data: AppHarness,
) -> None:
    at = run_page("pages/02_Asset_Detail.py")
    at.date_input(key="asset_detail_date_range").set_value(
        (date(2024, 1, 7), date(2024, 1, 7))
    ).run()

    assert_clean(at)
    assert any("No data available for TEST" in info.value for info in at.info)
    assert any("as of 2026-12-25" in caption.value for caption in at.caption)
    assert metric_value(at, "Close (EUR)") != "N/A"
    input_key = "val_scen_asset_detail_TEST_0_price_eur_value"
    at.number_input(key=input_key).set_value(110.0).run()
    assert_clean(at)
    assert metric_value(at, "Implied Limit (€)") == "110.00 €"


def test_screener_sector_filter_and_clear(mock_app_data: AppHarness) -> None:
    at = run_page("pages/03_Stock_Screener.py")
    assert any("Stock Screener" in title.value for title in at.title)
    sector_filter = next(
        multiselect
        for multiselect in at.multiselect
        if widget_label(multiselect) == "Select sectors"
    )

    sector_filter.set_value(["Technology"]).run()

    assert_clean(at)
    assert at.dataframe[0].value["ticker"].tolist() == ["TEST"]
    stats_table = next(
        element.value for element in at.dataframe if "valuation_badge" in element.value.columns
    )
    assert stats_table["pe_ratio"].tolist() == [24.0]
    assert stats_table["median_pe"].tolist() == [20.0]
    assert stats_table["forward_pe"].tolist() == [18.0]
    assert stats_table["fcf_yield"].tolist() == [5.0]
    assert stats_table["roce"].tolist() == [15.0]
    assert stats_table["ebit_margin"].tolist() == [20.0]
    assert stats_table["revenue_growth_5y_avg"].tolist() == [10.0]
    assert "revenue_growth" not in stats_table.columns
    assert stats_table.columns.tolist() == SCREENER_COLUMNS
    assert "tactical_badge" not in stats_table.columns
    assert not any("close_30d" in element.value.columns for element in at.dataframe)
    assert any("Five empirical bands" in caption.value for caption in at.caption)

    clear_filters = next(button for button in at.button if button.label == "Clear Filters")
    clear_filters.click().run()

    assert_clean(at)
    assert set(at.dataframe[0].value["ticker"]) == {"TEST", "Z_NEGATIVE"}


def test_screener_legend_explains_overview_then_optional_details(
    mock_app_data: AppHarness,
) -> None:
    at = run_page("pages/03_Stock_Screener.py")
    markdown = "\n".join(element.value for element in at.markdown)

    overview = markdown.index("**Overview — Watchlist Comparison**")
    optional_details = markdown.index("**Optional details — select comparison rows**")
    assert overview < optional_details
    for explanation in (
        "💶 Price (€)",
        "EUR price note",
        "💰 Med P/E",
        "model-only historical P50",
        "💰 Fwd P/E",
        "💎 ROCE / 💎 EBIT %",
        "🚀 5Y Avg Growth",
        "Revenue Growth (YoY)",
        "(P35, P65] no fill",
        "💎 Deep Pullback (<10%)",
        "🔥 Overextended (≥90%)",
        "⏱️ Valuation Class — SMA200",
        "⏱️ Tactical Class — 50-session Z-score",
        "💎 Oversold (z ≤ -2)",
        "🔥 Overbought (z ≥ 2)",
        "💶 Market Cap (EUR)",
        "💸 Payout",
        "💧 Cash Conv.",
        "🏰 Debt/EBIT",
        "📈 30d (€)",
    ):
        assert explanation in markdown


def test_screener_selected_details_follow_tickers_across_filter_changes(
    mock_app_data: AppHarness,
) -> None:
    at = run_page("pages/03_Stock_Screener.py")
    comparison = at.dataframe[1]
    assert comparison.value.columns.tolist() == [
        *SCREENER_COLUMNS[:2],
        "close_fx_reason",
        *SCREENER_COLUMNS[2:],
    ]
    assert "tactical_badge" not in comparison.value.columns
    chosen_row = comparison.value["name"].tolist().index("Negative Metrics Corp")
    select_dataframe_rows(at, comparison, [chosen_row])

    details = at.dataframe[2].value
    assert details.columns.tolist() == [
        "ticker",
        "market_cap_EUR",
        "tactical_badge",
        "revenue_growth",
        "total_payout_ratio",
        "cash_conversion_ratio",
        "net_debt_to_ebit",
        "close_30d",
    ]
    assert details["ticker"].tolist() == ["Z_NEGATIVE"]
    assert pd.isna(details["revenue_growth"].item())
    assert pd.isna(details["market_cap_EUR"].item())
    assert details["tactical_badge"].notna().all()
    assert len(details["close_30d"].iloc[0]) == 30
    assert pd.isna(details["close_30d"].iloc[0]).all()
    assert len(at.get("plotly_chart")) >= 4

    mock_app_data.data.metadata = mock_app_data.data.metadata.reverse()
    at.run()
    assert_clean(at)
    assert at.dataframe[2].value["ticker"].tolist() == ["Z_NEGATIVE"]

    at.multiselect(key="sector_filter").set_value(["Healthcare"]).run()
    assert_clean(at)
    assert at.dataframe[2].value["ticker"].tolist() == ["Z_NEGATIVE"]

    at.multiselect(key="sector_filter").set_value(["Technology"]).run()
    assert_clean(at)
    assert len(at.dataframe) == 2


def test_entry_selection_survives_reorder_and_drops_filtered_tickers(
    mock_app_data: AppHarness,
) -> None:
    at = run_page("pages/04_Entry_Analysis.py")
    selector = at.dataframe[0]
    chosen_row = selector.value["ticker"].tolist().index("TEST")
    select_dataframe_rows(at, selector, [chosen_row])
    assert status_table(at)["ticker"].tolist() == ["TEST"]

    mock_app_data.data.metadata = mock_app_data.data.metadata.reverse()
    at.run()
    assert_clean(at)
    assert at.dataframe[0].value["ticker"].tolist().index("TEST") != chosen_row
    assert status_table(at)["ticker"].tolist() == ["TEST"]

    # An event from before the reorder must not select another ticker in the live table.
    select_dataframe_rows(at, selector, [1 - chosen_row])
    assert status_table(at)["ticker"].tolist() == ["TEST"]

    mock_app_data.data.metadata = mock_app_data.data.metadata.filter(pl.col("ticker") != "TEST")
    at.run()
    assert_clean(at)
    assert len(at.dataframe) == 1


def test_entry_eur_native_toggle_and_chart_controls(mock_app_data: AppHarness) -> None:
    use_single_holding(mock_app_data)
    at = run_page("pages/04_Entry_Analysis.py", selected_stock="TEST")
    currency_toggle = next(
        toggle
        for toggle in at.toggle
        if widget_label(toggle) == "Show prices in EUR (off = native currency)"
    )
    assert currency_toggle.value is True
    eur_status = status_table(at)
    eur_limits = limit_table(at)
    assert eur_status["price_currency"].tolist() == ["EUR"]

    currency_toggle.set_value(False).run()

    assert_clean(at)
    native_status = status_table(at)
    assert native_status["price_currency"].tolist() == ["USD"]
    assert eur_status["z_score"].tolist() == native_status["z_score"].tolist()
    assert eur_status["trend_dist"].tolist() == native_status["trend_dist"].tolist()
    assert eur_status["valuation_rank"].tolist() == native_status["valuation_rank"].tolist()
    native_limits = limit_table(at)
    for column in ["safe", "balanced", "aggressive"]:
        assert (
            eur_limits[column].iloc[0].split(" (-")[1]
            == native_limits[column].iloc[0].split(" (-")[1]
        )

    comprehensive = next(
        toggle
        for toggle in at.toggle
        if widget_label(toggle) == "View Comprehensive Trend Analysis Charts"
    )
    comprehensive.set_value(True).run()
    assert_clean(at)

    observation_period = next(
        radio for radio in at.radio if widget_label(radio) == "Observation Period"
    )
    observation_period.set_value("6 Months").run()
    assert_clean(at)


def test_entry_strict_eur_gap_keeps_native_metrics(mock_app_data: AppHarness) -> None:
    use_single_holding(mock_app_data, ticker="Z_NEGATIVE")
    at = run_page("pages/04_Entry_Analysis.py", selected_stock="Z_NEGATIVE")

    eur_status = status_table(at)
    assert eur_status["price_currency"].tolist() == ["EUR"]
    assert pd.isna(eur_status["price"].iloc[0])
    assert pd.notna(eur_status["z_score"].iloc[0])
    eur_limits = limit_table(at)
    assert eur_limits["current"].tolist() == ["N/A"]
    assert "unsupported currency AUD" in eur_limits["fx_reason"].iloc[0]

    currency_toggle = next(
        toggle
        for toggle in at.toggle
        if widget_label(toggle) == "Show prices in EUR (off = native currency)"
    )
    currency_toggle.set_value(False).run()

    assert_clean(at)
    native_status = status_table(at)
    assert native_status["price_currency"].tolist() == ["AUD"]
    assert pd.notna(native_status["price"].iloc[0])
    assert eur_status["z_score"].tolist() == native_status["z_score"].tolist()
    assert eur_status["trend_dist"].tolist() == native_status["trend_dist"].tolist()
    assert eur_status["valuation_rank"].tolist() == native_status["valuation_rank"].tolist()
    assert limit_table(at)["current"].iloc[0] != "N/A"


def test_llm_context_selection_controls(mock_app_data: AppHarness) -> None:
    at = run_page("pages/05_LLM_Context.py")
    assert any("LLM Context Export" in title.value for title in at.title)
    select_all = next(
        toggle
        for toggle in at.toggle
        if widget_label(toggle) == "Select all tickers from the filtered portfolios"
    )

    select_all.set_value(False).run()
    assert_clean(at)
    assert select_all.value is False

    info_select = next(
        multiselect
        for multiselect in at.multiselect
        if widget_label(multiselect) == "Select the types of information to include in the export:"
    )
    info_select.set_value([]).run()
    assert_clean(at)
    assert info_select.value == []


def test_llm_context_exports_numeric_metrics_and_nulls(mock_app_data: AppHarness) -> None:
    use_single_holding(mock_app_data)
    mock_app_data.data.fundamentals = mock_app_data.data.fundamentals.with_columns(
        roce=pl.lit(None, dtype=pl.Float64)
    )
    mock_app_data.data.prices = mock_app_data.data.prices.with_columns(
        low=pl.lit(float("nan"), dtype=pl.Float64)
    )
    at = run_page("pages/05_LLM_Context.py", selected_stock="TEST")
    assert_clean(at)
    payload = json.loads(at.json[0].value)
    json.dumps(payload, allow_nan=False)

    history = payload["price_history"]
    assert isinstance(history["data"][-1][history["columns"].index("close")], float)
    assert history["data"][-1][history["columns"].index("low")] is None
    assert isinstance(history["data"][-1][history["columns"].index("volume")], int)
    fundamentals = payload["fundamentals"]
    row = dict(zip(fundamentals["columns"], fundamentals["data"][0], strict=True))
    assert row["roce"] is None
    assert row["diluted_eps"] == 1.2
    assert row["currency"] == "USD"
    timing = payload["timing_data"]
    assert "currency" not in timing["columns"]
    assert isinstance(timing["data"][0][timing["columns"].index("close")], float)
    assert isinstance(timing["data"][0][timing["columns"].index("sma200_percentile")], float)
    assert timing["data"][0][timing["columns"].index("valuation_class")] == "⚡ Extended"
    valuation = payload["valuations"]
    assert "currency" not in valuation["columns"]
    assert isinstance(valuation["data"][0][valuation["columns"].index("close")], float)
    assert payload["metadata"]["data"][0][payload["metadata"]["columns"].index("name")] == (
        "Test Corporation"
    )
    assert payload["strategy_context"]["execution_rules"]["sleep_test"] == (
        "Volatility is acceptable; sell ONLY on thesis breach (Governance fraud, Moat erosion)."
    )


def test_reverse_dcf_scenario_controls(mock_app_data: AppHarness) -> None:
    use_single_holding(mock_app_data)
    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")
    margin_mode = next(
        control for control in at.segmented_control if widget_label(control) == "Profit Margin Mode"
    )

    margin_mode.set_value("linear").run()
    assert_clean(at)
    assert "Projected Profit Margin in 5 Years" in [slider.label for slider in at.slider]

    cc_mode = next(
        control
        for control in at.segmented_control
        if widget_label(control) == "Cash Conversion Mode"
    )
    cc_mode.set_value("linear").run()
    assert_clean(at)
    assert "Projected Cash Conversion in 5 Years" in [slider.label for slider in at.slider]

    initial_value = metric_value(at, "Value per Share")
    sliders = {slider.label: slider for slider in at.slider}
    sliders["Projected Profit Margin in 5 Years"].set_value(20.0)
    sliders["Projected Profit Margin in 10 Years"].set_value(30.0)
    sliders["Projected Cash Conversion in 5 Years"].set_value(70.0)
    sliders["Projected Cash Conversion in 10 Years"].set_value(110.0)
    at.run()

    assert_clean(at)
    assert metric_value(at, "Value per Share") != initial_value
    payloads = [json.loads(element.value) for element in at.json]
    inputs = next(payload["dcf_inputs"] for payload in payloads if "dcf_inputs" in payload)
    assert inputs["projected_margin_5y"] == pytest.approx(0.20)
    assert inputs["projected_margin_10y"] == pytest.approx(0.30)
    assert inputs["projected_cc_5y"] == pytest.approx(0.70)
    assert inputs["projected_cc_10y"] == pytest.approx(1.10)
    assert inputs["cc_mode"] == "linear"

    granularity = next(
        control for control in at.segmented_control if widget_label(control) == "Granularity"
    )
    granularity.set_value("buckets").run()
    assert_clean(at)
    assert granularity.value == "buckets"
    assert all(
        widget_label(control) != "Select variables to vary on X-Axis" for control in at.multiselect
    )


@pytest.mark.parametrize(
    ("growth_5y_avg", "revenue_growth", "expected_metric"),
    [
        (None, -0.20, "N/A"),
        (-0.20, 0.10, "-20.0%"),
        (None, None, "N/A"),
    ],
    ids=["negative-fallback", "negative-primary", "missing-both"],
)
def test_reverse_dcf_negative_or_missing_growth_defaults_are_clamped(
    mock_app_data: AppHarness,
    growth_5y_avg: float | None,
    revenue_growth: float | None,
    expected_metric: str,
) -> None:
    use_single_holding(mock_app_data)
    mock_app_data.data.fundamentals = mock_app_data.data.fundamentals.with_columns(
        pl.lit(-0.20).alias("net_profit_margin"),
        pl.lit(revenue_growth, dtype=pl.Float64).alias("revenue_growth"),
        pl.lit(growth_5y_avg, dtype=pl.Float64).alias("revenue_growth_5y_avg"),
        pl.lit(-0.20).alias("cash_conversion_ratio"),
    )

    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")

    slider_values = {slider.label: slider.value for slider in at.slider}
    assert slider_values["Profit Margin (constant from Year 5)"] == 0.0
    assert slider_values["Projected Revenue Growth Rate in 5 Years"] == 0.0
    assert slider_values["Constant Cash Conversion (Years 1–10)"] == 0.0
    assert metric_value(at, "5Y Avg Revenue Growth") == expected_metric


@pytest.mark.parametrize("growth_5y_avg", [None, float("nan"), float("inf")])
def test_reverse_dcf_growth_default_falls_back_to_yoy(
    mock_app_data: AppHarness, growth_5y_avg: float | None
) -> None:
    use_single_holding(mock_app_data)
    mock_app_data.data.fundamentals = mock_app_data.data.fundamentals.with_columns(
        pl.lit(0.20).alias("revenue_growth"),
        pl.lit(growth_5y_avg, dtype=pl.Float64).alias("revenue_growth_5y_avg"),
    )

    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")

    for prefix in ("single_TEST", "scenario_a_TEST", "scenario_b_TEST"):
        assert at.slider(key=f"{prefix}_growth_5y").value == 20.0


def test_reverse_dcf_invalid_model_median_renders_na(
    mock_app_data: AppHarness,
) -> None:
    schema = mock_app_data.data.valuation_baselines.schema
    rows = mock_app_data.data.valuation_baselines.to_dicts()
    pe = next(row for row in rows if row["metric"] == "pe_ratio")
    pe["p50"] = float("nan")
    mock_app_data.data.valuation_baselines = pl.DataFrame(rows, schema=schema)
    use_single_holding(mock_app_data)

    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")

    median_metrics = [metric for metric in at.metric if metric.label == "Model Median P/E"]
    assert median_metrics
    assert all(metric.value == "N/A" for metric in median_metrics)
    assert any(
        "N/A (reliable model history is unavailable)" in markdown.value for markdown in at.markdown
    )


@pytest.mark.parametrize(
    ("source", "expected_label"),
    [
        ("TTM", "Current FCF Yield (TTM)"),
        ("Annual", "Current FCF Yield (Annual)"),
        ("N/A", "Current FCF Yield"),
    ],
)
def test_reverse_dcf_fcf_yield_metric_and_caption_are_deduplicated(
    mock_app_data: AppHarness,
    source: str,
    expected_label: str,
) -> None:
    mock_app_data.data.prices = mock_app_data.data.prices.with_columns(
        pl.when(pl.col("ticker") == "TEST")
        .then(pl.lit(source))
        .otherwise(pl.col("fcf_source"))
        .alias("fcf_source")
    )
    annual_yield = dcf_logic.get_dcf_baseline(
        mock_app_data.data, FXEngine(mock_app_data.data.prices), "TEST"
    ).annual_fcf_yield
    assert annual_yield is not None
    use_single_holding(mock_app_data)

    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")

    current_yield_metrics = [
        metric for metric in at.metric if metric.label.startswith("Current FCF Yield")
    ]
    assert [metric.label for metric in current_yield_metrics] == [expected_label]
    annual_captions = [
        caption.value for caption in at.caption if caption.value.startswith("Annual FCF Yield:")
    ]
    expected_captions = [f"Annual FCF Yield: {annual_yield:.1%}"] if source == "TTM" else []
    assert annual_captions == expected_captions
    assert all(metric.label != "Annual FCF Yield" for metric in at.metric)


def test_reverse_dcf_metric_definitions_are_collapsed(
    mock_app_data: AppHarness,
) -> None:
    use_single_holding(mock_app_data)
    current_data = dcf_logic.get_dcf_baseline(
        mock_app_data.data, FXEngine(mock_app_data.data.prices), "TEST"
    )

    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")

    expanders = [
        expander for expander in at.expander if expander.label == "Metric definitions & provenance"
    ]
    assert len(expanders) == 1
    assert not expanders[0].proto.expanded
    markdown = "\n".join(element.value for element in at.markdown)
    assert current_data.observed_fcf_report_date is not None
    assert current_data.observed_fcf_report_date.isoformat() in markdown
    assert "FCF provenance:** TTM" in markdown
    for definition in (
        "FCF₀ / shares / P₀",
        "Annual FCF / shares / P₀",
        "FCF₁ / V_DCF",
        "FCF₁ / P₀",
        "Currency comparability:",
        "Strict EUR:",
    ):
        assert definition in markdown
    assert not any(
        "provenance" in caption.value or "FCF₀" in caption.value for caption in at.caption
    )


def test_reverse_dcf_context_chart_tabs_render(mock_app_data: AppHarness) -> None:
    use_single_holding(mock_app_data)
    mock_app_data.data.fundamentals = mock_app_data.data.fundamentals.with_columns(
        pl.lit(0.10).alias("revenue_growth"),
        pl.lit(0.20).alias("revenue_growth_5y_avg"),
    )

    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")

    tabs = {tab.label: tab for tab in at.tabs}
    assert {"Margin & Growth", "Cash Conversion", "P/E & FCF Yield"}.issubset(tabs)
    (margin_chart,) = tabs["Margin & Growth"].get("plotly_chart")
    assert "5Y Avg Revenue Growth" in margin_chart.proto.spec
    assert metric_value(at, "5Y Avg Revenue Growth") == "20.0%"
    for prefix in ("single_TEST", "scenario_a_TEST", "scenario_b_TEST"):
        assert at.slider(key=f"{prefix}_growth_5y").value == 20.0
    assert len(tabs["Cash Conversion"].get("plotly_chart")) == 1
    assert len(tabs["P/E & FCF Yield"].get("plotly_chart")) == 2


def test_reverse_dcf_empty_cash_conversion_series_renders_info(
    mock_app_data: AppHarness,
) -> None:
    use_single_holding(mock_app_data)
    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")
    mode_key = "single_TEST_cc_mode"
    next(control for control in at.segmented_control if control.key == mode_key).set_value(
        "linear"
    ).run()
    assert at.session_state[mode_key] == "linear"

    mock_app_data.data.fundamentals = mock_app_data.data.fundamentals.with_columns(
        pl.lit(None, dtype=pl.Float64).alias("cash_conversion_ratio")
    )
    at.run()
    assert_clean(at)
    assert at.session_state[mode_key] == "constant"
    assert at.slider(key="single_TEST_cc_constant").value == 100.0

    cash_tab = next(tab for tab in at.tabs if tab.label == "Cash Conversion")
    assert not cash_tab.get("plotly_chart")
    assert [info.value for info in cash_tab.info] == ["Cash conversion data not available."]


def test_reverse_dcf_charts_include_reports_outside_baseline(mock_app_data: AppHarness) -> None:
    use_single_holding(mock_app_data)
    fundamentals = mock_app_data.data.fundamentals.head(1)
    mock_app_data.data.fundamentals = pl.concat(
        [
            fundamentals.with_columns(
                date=pl.lit(date(year, 12, 31)),
                report_date=pl.lit(None if year == 2021 else date(year, 12, 31), dtype=pl.Date),
                cash_conversion_ratio=pl.lit(0.9 if year == 2021 else None, dtype=pl.Float64),
            )
            for year in range(2021, 2027)
        ]
    )
    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")
    assert_clean(at)

    tabs = {tab.label: tab for tab in at.tabs}
    for label in ("Margin & Growth", "Cash Conversion"):
        (chart,) = tabs[label].get("plotly_chart")
        assert "2021-12-31" in chart.proto.spec
    payload = json.loads(at.json[0].value)
    assert len(payload["current_stock_data"]["annual_history"]) == 5
    assert payload["current_stock_data"]["mean_cash_conversion_ratio"] is None


def test_reverse_dcf_invalid_shares_and_eps_render_unavailable(
    mock_app_data: AppHarness,
) -> None:
    mock_app_data.data.fundamentals = mock_app_data.data.fundamentals.with_columns(
        pl.lit(0.0).alias("diluted_average_shares"),
        pl.lit(0.0).alias("diluted_eps"),
    )
    use_single_holding(mock_app_data)

    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")

    assert metric_value(at, "Value per Share") == "N/A"
    assert metric_value(at, "Implied P/E") == "N/A"
    assert metric_value(at, "Scenario A Value per Share") == "N/A"
    assert metric_value(at, "Scenario B Value per Share") == "N/A"
    assert eur_captions(at)[1:] == ["EUR: N/A (invalid native amount for EUR conversion)"] * 3
    assert any("Value distribution unavailable" in info.value for info in at.info)


def test_reverse_dcf_overflow_renders_and_exports_null_company_totals(
    mock_app_data: AppHarness,
) -> None:
    use_single_holding(mock_app_data)
    mock_app_data.data.fundamentals = mock_app_data.data.fundamentals.with_columns(
        revenue=pl.lit(1e308)
    )
    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")

    assert_clean(at)
    assert metric_value(at, "Total Company Value") == "N/A"
    payloads = [json.loads(element.value) for element in at.json]
    json.dumps(payloads, allow_nan=False)
    single, comparison = payloads
    for scenario in (single, comparison["scenario_a"], comparison["scenario_b"]):
        result = scenario["dcf_result"]
        assert result["total_value"] is None
        assert result["terminal_value"] is None
        assert result["value_per_share_eur"] is None
        assert result["value_eur_fx_reason"] == "invalid native amount for EUR conversion"


def test_reverse_dcf_scenario_a_b_parity_and_widget_isolation(
    mock_app_data: AppHarness,
) -> None:
    use_single_holding(mock_app_data)
    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")
    metric_suffixes = [
        "Value per Share",
        "Implied P/E",
        "Implied FCF Yield @ DCF Value (Y1)",
        "Forward FCF Yield @ Current Price (Y1)",
        "Terminal Value Share",
    ]

    for suffix in metric_suffixes:
        assert metric_value(at, f"Scenario A {suffix}") == metric_value(at, f"Scenario B {suffix}")
    captions = eur_captions(at)
    assert len(captions) == 4
    assert captions[0] == "EUR: 118.76 €"
    assert captions[-2] == captions[-1]
    assert all("N/A" not in caption for caption in captions)
    assert all("(EUR)" not in metric.label for metric in at.metric)
    growth_widget_a = "scenario_a_TEST_growth_5y"
    growth_widget_b = "scenario_b_TEST_growth_5y"
    scenario_b_growth = at.slider(key=growth_widget_b).value
    scenario_b_native = metric_value(at, "Scenario B Value per Share")
    scenario_a_native = metric_value(at, "Scenario A Value per Share")

    at.slider(key=growth_widget_a).set_value(12.5).run()

    assert_clean(at)
    assert at.slider(key=growth_widget_b).value == scenario_b_growth
    assert metric_value(at, "Scenario B Value per Share") == scenario_b_native
    assert metric_value(at, "Scenario A Value per Share") != scenario_a_native


def test_reverse_dcf_single_scenario_copy_is_explicit_and_ticker_scoped(
    mock_app_data: AppHarness,
) -> None:
    use_single_holding(mock_app_data)
    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")
    growth_widget_single = "single_TEST_growth_5y"
    growth_widget_a = "scenario_a_TEST_growth_5y"
    growth_widget_b = "scenario_b_TEST_growth_5y"
    other_ticker_state = {
        "single_Z_NEGATIVE_growth_5y": 7.0,
        "scenario_a_Z_NEGATIVE_growth_5y": 8.0,
        "scenario_b_Z_NEGATIVE_growth_5y": 9.0,
    }
    for key, value in other_ticker_state.items():
        at.session_state[key] = value

    def click_copy(label: str) -> None:
        next(button for button in at.button if button.label == label).click().run()
        assert_clean(at)

    at.slider(key=growth_widget_single).set_value(16.0).run()
    at.slider(key="single_TEST_discount_rate").set_value(12.5).run()
    assert_clean(at)
    click_copy("Copy Single → A & B")

    source_prefix = "single_TEST_"
    single_values = {
        key[len(source_prefix) :]: value
        for key, value in at.session_state.items()
        if isinstance(key, str) and key.startswith(source_prefix)
    }
    assert single_values
    for target_prefix in ("scenario_a_TEST_", "scenario_b_TEST_"):
        for suffix, value in single_values.items():
            assert at.session_state[f"{target_prefix}{suffix}"] == value

    at.slider(key=growth_widget_single).set_value(21.0).run()
    assert_clean(at)
    assert at.slider(key=growth_widget_a).value == 16.0
    assert at.slider(key=growth_widget_b).value == 16.0

    click_copy("Copy Single → A")
    assert at.slider(key=growth_widget_a).value == 21.0
    assert at.slider(key=growth_widget_b).value == 16.0

    at.slider(key=growth_widget_single).set_value(24.0).run()
    assert_clean(at)
    assert at.slider(key=growth_widget_a).value == 21.0
    assert at.slider(key=growth_widget_b).value == 16.0

    click_copy("Copy Single → B")
    assert at.slider(key=growth_widget_a).value == 21.0
    assert at.slider(key=growth_widget_b).value == 24.0
    for key, value in other_ticker_state.items():
        assert at.session_state[key] == value


def test_reverse_dcf_scenario_comparison_json_export(
    mock_app_data: AppHarness,
) -> None:
    use_single_holding(mock_app_data)
    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")
    growth_widget_a = "scenario_a_TEST_growth_5y"
    at.slider(key=growth_widget_a).set_value(12.5).run()
    assert_clean(at)

    payloads = [json.loads(element.value) for element in at.json]
    json.dumps(payloads, allow_nan=False)
    export = next(payload for payload in payloads if "scenario_a" in payload)

    assert set(export) == {"current_stock_data", "scenario_a", "scenario_b"}
    assert export["current_stock_data"]["ticker"] == "TEST"
    assert set(export["scenario_a"]) == {"dcf_inputs", "dcf_result"}
    assert set(export["scenario_b"]) == {"dcf_inputs", "dcf_result"}
    assert export["scenario_a"]["dcf_inputs"]["projected_growth_5y"] == pytest.approx(0.125)
    assert export["scenario_b"]["dcf_inputs"]["projected_growth_5y"] == pytest.approx(0.10)
    assert (
        export["scenario_a"]["dcf_result"]["total_value_per_share"]
        != export["scenario_b"]["dcf_result"]["total_value_per_share"]
    )
    single = next(payload for payload in payloads if "dcf_inputs" in payload)
    for scenario in (single, export["scenario_a"], export["scenario_b"]):
        result = scenario["dcf_result"]
        expected_eur = result["total_value_per_share"] / 1.25
        assert result["value_per_share_eur"] == pytest.approx(expected_eur)
        assert result["value_eur_fx_reason"] is None


def test_reverse_dcf_form_defaults_are_scoped_to_selected_ticker(
    mock_app_data: AppHarness,
) -> None:
    second_fundamentals = mock_app_data.data.fundamentals.with_columns(
        pl.lit("Z_NEGATIVE").alias("ticker"),
        pl.lit("AUD").alias("currency"),
        pl.lit(0.25).alias("net_profit_margin"),
        pl.lit(0.20).alias("revenue_growth"),
        pl.lit(0.80).alias("cash_conversion_ratio"),
    )
    mock_app_data.data.fundamentals = pl.concat(
        [mock_app_data.data.fundamentals, second_fundamentals]
    )
    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")
    for prefix in ("single_TEST", "scenario_a_TEST", "scenario_b_TEST"):
        margin_widget = f"{prefix}_margin_constant"
        at.slider(key=margin_widget).set_value(33.0).run()
        assert_clean(at)

    at.session_state["dcf_stock_selection_selected_tickers"] = ["Z_NEGATIVE"]
    at.run()

    assert_clean(at)
    for prefix in ("single_Z_NEGATIVE", "scenario_a_Z_NEGATIVE", "scenario_b_Z_NEGATIVE"):
        assert at.slider(key=f"{prefix}_margin_constant").value == 25.0
        assert at.slider(key=f"{prefix}_growth_5y").value == 10.0
        assert at.slider(key=f"{prefix}_cc_constant").value == 80.0
        assert at.slider(key=f"{prefix}_terminal_pe").value == 20


def test_reverse_dcf_unsupported_fx_preserves_native_targets_and_explains_na(
    mock_app_data: AppHarness,
) -> None:
    mock_app_data.data.prices = mock_app_data.data.prices.with_columns(
        pl.when(pl.col("ticker") == "TEST")
        .then(pl.lit("KRW"))
        .otherwise(pl.col("currency"))
        .alias("currency"),
        pl.when(pl.col("ticker") == "TEST")
        .then(pl.lit("KRW"))
        .otherwise(pl.col("fcf_currency"))
        .alias("fcf_currency"),
    )
    mock_app_data.data.fundamentals = mock_app_data.data.fundamentals.with_columns(
        pl.lit("KRW").alias("currency")
    )
    use_single_holding(mock_app_data)

    at = run_page("pages/06_Reverse_DCF_Simulation.py", selected_stock="TEST")

    assert metric_value(at, "Current Price").endswith(" KRW")
    assert metric_value(at, "Value per Share").endswith(" KRW")
    assert metric_value(at, "Scenario A Value per Share").endswith(" KRW")
    assert metric_value(at, "Scenario B Value per Share").endswith(" KRW")
    assert eur_captions(at) == ["EUR: N/A (unsupported currency KRW for EUR conversion)"] * 4
    assert all("(EUR)" not in metric.label for metric in at.metric)
    single, comparison = (json.loads(element.value) for element in at.json)
    for scenario in (single, comparison["scenario_a"], comparison["scenario_b"]):
        result = scenario["dcf_result"]
        assert result["value_per_share_eur"] is None
        assert result["value_eur_fx_reason"] == "unsupported currency KRW for EUR conversion"
