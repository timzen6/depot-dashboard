"""Characterization tests for Asset Detail charts and analyst cards."""

import math
from datetime import date
from typing import Any

import polars as pl
import pytest

from src.analysis.fx import FXEngine
from src.app.logic.stock_detail import (
    MARKET_CAP_HISTORY_SCHEMA,
    prepare_market_cap_history,
    resolve_price_history_start,
)
from src.app.views import stock_detail
from src.core.stock_data import StockData


def _fundamentals() -> pl.DataFrame:
    rows = [
        {
            "ticker": "TEST",
            "date": date(2024, 12, 31),
            "currency": "USD",
            "revenue": 1_000_000_000.0,
            "net_income": 100_000_000.0,
            "roce": 0.15,
            "rotce": 0.18,
            "gross_margin": 0.40,
            "ebit_margin": 0.20,
            "net_profit_margin": 0.10,
            "free_cash_flow": 100.0,
            "cash_conversion_ratio": 0.90,
            "total_payout_ratio": 0.50,
            "dividend_payout_ratio": 0.30,
            "buyback_payout_ratio": 0.20,
            "goodwill_and_other_intangible_assets": 80.0,
            "goodwill": 50.0,
            "intangible_assets": 30.0,
            "total_assets": 1_000.0,
            "revenue_growth": 0.10,
            "revenue_growth_5y_avg": None,
            "net_income_growth": 0.08,
            "net_debt": 50.0,
            "net_debt_to_ebit": 0.25,
            "net_debt_to_ebitda": 0.20,
        },
        {
            "ticker": "TEST",
            "date": date(2025, 12, 31),
            "currency": "USD",
            "revenue": 1_100_000_000.0,
            "net_income": -10_000_000.0,
            "roce": 0.16,
            "rotce": 0.19,
            "gross_margin": 0.41,
            "ebit_margin": 0.21,
            "net_profit_margin": 0.11,
            "free_cash_flow": -50.0,
            "cash_conversion_ratio": None,
            "total_payout_ratio": None,
            "dividend_payout_ratio": None,
            "buyback_payout_ratio": None,
            "goodwill_and_other_intangible_assets": 90.0,
            "goodwill": 55.0,
            "intangible_assets": 35.0,
            "total_assets": 1_100.0,
            "revenue_growth": None,
            "revenue_growth_5y_avg": 0.07,
            "net_income_growth": 0.09,
            "net_debt": None,
            "net_debt_to_ebit": 0.30,
            "net_debt_to_ebitda": 0.22,
        },
        {
            "ticker": "TEST",
            "date": date(2026, 12, 15),
            "currency": "USD",
            "revenue": 1_200_000_000.0,
            "net_income": 120_000_000.0,
            "roce": 0.17,
            "rotce": 0.20,
            "gross_margin": 0.42,
            "ebit_margin": 0.22,
            "net_profit_margin": 0.12,
            "free_cash_flow": 200.0,
            "cash_conversion_ratio": 1.10,
            "total_payout_ratio": 0.60,
            "dividend_payout_ratio": 0.40,
            "buyback_payout_ratio": 0.20,
            "goodwill_and_other_intangible_assets": 100.0,
            "goodwill": 60.0,
            "intangible_assets": 40.0,
            "total_assets": 1_200.0,
            "revenue_growth": 0.12,
            "revenue_growth_5y_avg": None,
            "net_income_growth": 0.13,
            "net_debt": 60.0,
            "net_debt_to_ebit": 0.35,
            "net_debt_to_ebitda": 0.24,
        },
    ]
    return pl.DataFrame(rows)


def _capture_charts(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[list[Any], list[list[str]]]:
    from contextlib import nullcontext

    figures: list[Any] = []
    tab_labels: list[list[str]] = []

    def contexts(spec: int | list[Any]) -> list[Any]:
        count = spec if isinstance(spec, int) else len(spec)
        return [nullcontext() for _ in range(count)]

    def capture_tabs(labels: list[str]) -> list[Any]:
        tab_labels.append(labels)
        return [nullcontext() for _ in labels]

    monkeypatch.setattr(stock_detail.st, "columns", contexts)
    monkeypatch.setattr(stock_detail.st, "tabs", capture_tabs)
    monkeypatch.setattr(
        stock_detail.st,
        "plotly_chart",
        lambda fig, **kwargs: figures.append(fig),
    )
    monkeypatch.setattr(stock_detail.st, "subheader", lambda *args, **kwargs: None)
    monkeypatch.setattr(stock_detail.st, "metric", lambda *args, **kwargs: None)
    monkeypatch.setattr(stock_detail.st, "caption", lambda *args, **kwargs: None)
    monkeypatch.setattr(stock_detail.st, "info", lambda *args, **kwargs: None)
    return figures, tab_labels


def _stock_data(fundamentals: pl.DataFrame) -> StockData:
    return StockData(ticker="TEST", prices=pl.DataFrame(), fundamentals=fundamentals)


def test_quality_grouped_charts_preserve_traces_labels_and_scales(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    figures, tab_labels = _capture_charts(monkeypatch)

    stock_detail.render_quality_chart(_fundamentals())

    assert tab_labels == [
        [
            "Capital Efficiency",
            "Margins",
            "Cash Flow",
            "Cash Conversion Ratio",
            "Capital Allocation",
            "M&A Indicators",
        ]
    ]
    assert [fig.layout.title.text for fig in figures] == [
        "TEST Return on Capital Employed (ROCE / ROTCE)",
        "TEST Gross and EBIT Margins",
        "TEST Free Cash Flow",
        "TEST Cash Conversion Ratio (FCF / Net Income)",
        "TEST Capital Allocation (Payout as % of Free Cash Flow)",
        "TEST M&A Indicators",
    ]
    assert all(fig.layout.height == 400 for fig in figures)
    assert all(fig.layout.template.layout.paper_bgcolor == "white" for fig in figures)

    roce, margins, _, _, _, ma = figures
    assert roce.layout.barmode == "group"
    assert roce.layout.yaxis.range == (0, 100)
    roce_traces = {trace.name: trace for trace in roce.data}
    assert list(roce_traces["ROCE %"].y) == pytest.approx([15.0, 16.0, 17.0])
    assert list(roce_traces["ROTCE %"].y) == pytest.approx([18.0, 19.0, 20.0])
    assert roce_traces["ROCE %"].hovertemplate.startswith("variable=ROCE %<br>Date=")
    assert "Percentage (%)=%{y}" in roce_traces["ROCE %"].hovertemplate

    assert margins.layout.barmode == "group"
    margin_traces = {trace.name: trace for trace in margins.data}
    assert list(margin_traces) == ["Gross Margin", "EBIT Margin", "Net Profit Margin"]
    assert list(margin_traces["Gross Margin"].y) == pytest.approx([40.0, 41.0, 42.0])
    assert list(margin_traces["EBIT Margin"].y) == pytest.approx([20.0, 21.0, 22.0])
    assert list(margin_traces["Net Profit Margin"].y) == pytest.approx([10.0, 11.0, 12.0])
    assert margin_traces["Gross Margin"].hovertemplate.startswith(
        "Margin Type=Gross Margin<br>Date="
    )

    assert ma.layout.barmode == "group"
    assert ma.layout.xaxis.title.text == "Date"
    assert ma.layout.yaxis.title.text == "Amount ($)"
    ma_traces = {trace.name: trace for trace in ma.data}
    assert list(ma_traces["Goodwill & Intangibles"].y) == [80.0, 90.0, 100.0]
    assert list(ma_traces["Goodwill"].y) == [50.0, 55.0, 60.0]
    assert list(ma_traces["Intangibles"].y) == [30.0, 35.0, 40.0]
    assert ma_traces["Goodwill"].hovertemplate.startswith("variable=Goodwill<br>date=")


def test_quality_explicit_charts_keep_native_fcf_and_reference_lines(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    figures, _ = _capture_charts(monkeypatch)
    captions: list[str] = []
    monkeypatch.setattr(stock_detail.st, "caption", captions.append)

    stock_detail.render_quality_chart(_fundamentals())

    fcf, ccr, payout = figures[2:5]
    fcf_traces = {trace.name: trace for trace in fcf.data}
    assert list(fcf_traces["True"].y) == [100.0, 200.0]
    assert list(fcf_traces["False"].y) == [-50.0]
    assert "Free Cash Flow ($)=%{y}" in fcf_traces["True"].hovertemplate
    assert fcf.layout.showlegend is False

    assert list(ccr.data[0].y) == pytest.approx([90.0, 110.0])
    assert [(shape.y0, shape.line.dash) for shape in ccr.layout.shapes] == [(100, "dash")]
    assert payout.layout.barmode == "stack"
    payout_traces = {trace.name: trace for trace in payout.data}
    assert list(payout_traces["Dividend Payout (%)"].y) == pytest.approx([30.0, 40.0])
    assert list(payout_traces["Buyback Payout (%)"].y) == pytest.approx([20.0, 20.0])
    assert [(shape.y0, shape.line.dash) for shape in payout.layout.shapes] == [(100, "dash")]
    assert any("zero/negative net income" in caption for caption in captions)
    assert any("zero/negative FCF" in caption for caption in captions)


def test_growth_charts_preserve_projection_scale_labels_and_nulls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    figures, tab_labels = _capture_charts(monkeypatch)
    metrics: dict[str, tuple[str, str | None]] = {}

    def capture_metric(label: str, value: str, **kwargs: Any) -> None:
        metrics[label] = (value, kwargs.get("help"))

    monkeypatch.setattr(stock_detail.st, "metric", capture_metric)
    stock_detail.render_growth_data(_stock_data(_fundamentals()))

    assert tab_labels == [["Growth Metrics", "Total Revenue & Net Income"]]
    assert metrics["Latest Revenue Growth"][0] == "12.00%"
    assert metrics["Latest Net Income Growth"][0] == "13.00%"
    assert metrics["5Y Avg Revenue Growth"][0] == "N/A"
    assert "3–5 contiguous valid positive-revenue annual changes" in (
        metrics["5Y Avg Revenue Growth"][1] or ""
    )
    growth, revenue_income = figures
    assert growth.layout.barmode == "group"
    growth_traces = {trace.name: trace for trace in growth.data}
    revenue_growth = list(growth_traces["Revenue Growth"].y)
    assert revenue_growth[0] == 10.0
    assert math.isnan(revenue_growth[1])
    assert revenue_growth[2] == 12.0
    assert list(growth_traces["Net Income Growth"].y) == pytest.approx([8.0, 9.0, 13.0])
    average_growth = list(growth_traces["5Y Avg Revenue Growth"].y)
    assert math.isnan(average_growth[0])
    assert average_growth[1] == pytest.approx(7.0)
    assert math.isnan(average_growth[2])
    average_trace = growth_traces["5Y Avg Revenue Growth"]
    assert average_trace.marker.color == stock_detail.COLOR_SCALE_CONTRAST[2]
    assert growth_traces["Revenue Growth"].hovertemplate.startswith(
        "metric=Revenue Growth<br>Date="
    )
    assert "Growth (%)=%{y}" in growth_traces["Revenue Growth"].hovertemplate

    assert revenue_income.layout.barmode == "group"
    revenue_traces = {trace.name: trace for trace in revenue_income.data}
    assert list(revenue_traces["Total Revenue"].y) == pytest.approx([1.0, 1.1, 1.2])
    assert list(revenue_traces["Net Income"].y) == pytest.approx([0.1, -0.01, 0.12])
    assert "Amount B($)=%{y}" in revenue_traces["Total Revenue"].hovertemplate


def test_health_charts_preserve_native_debt_and_unscaled_ratios(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    figures, tab_labels = _capture_charts(monkeypatch)

    stock_detail.render_health_data(_stock_data(_fundamentals()))

    assert tab_labels == [["Net Debt", "Net Debt to EBIT"]]
    net_debt, debt_ratios = figures
    assert list(net_debt.data[0].y) == [50.0, 60.0]
    assert "Net Debt ($)=%{y}" in net_debt.data[0].hovertemplate
    assert debt_ratios.layout.barmode == "group"
    ratio_traces = {trace.name: trace for trace in debt_ratios.data}
    assert list(ratio_traces["Net Debt to EBIT"].y) == pytest.approx([0.25, 0.30, 0.35])
    assert list(ratio_traces["Net Debt to EBITDA"].y) == pytest.approx([0.20, 0.22, 0.24])
    assert ratio_traces["Net Debt to EBIT"].hovertemplate.startswith(
        "Metric=Net Debt to EBIT<br>Date="
    )
    assert "Debt Ratio=%{y}" in ratio_traces["Net Debt to EBIT"].hovertemplate


def test_quality_fcf_chart_stays_native_while_cards_use_strict_eur(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    figures, _ = _capture_charts(monkeypatch)
    metrics: dict[str, str] = {}
    captions: list[str] = []
    monkeypatch.setattr(
        stock_detail.st,
        "metric",
        lambda label, value, **kwargs: metrics.__setitem__(label, value),
    )
    monkeypatch.setattr(stock_detail.st, "caption", captions.append)
    prices = pl.DataFrame(schema={"ticker": pl.String, "date": pl.Date, "close": pl.Float64})

    stock_detail.render_quality_data(
        _stock_data(_fundamentals()),
        FXEngine(prices),
    )

    fcf = next(fig for fig in figures if fig.layout.title.text == "TEST Free Cash Flow")
    fcf_traces = {trace.name: trace for trace in fcf.data}
    assert list(fcf_traces["True"].y) == [100.0, 200.0]
    assert list(fcf_traces["False"].y) == [-50.0]
    assert metrics["Free Cash Flow"] == "N/A"
    assert any("Latest EUR free cash flow unavailable" in caption for caption in captions)
    assert any("missing FX rate series for USD/EUR" in caption for caption in captions)


@pytest.mark.parametrize(
    ("peg", "pegy", "expected_peg", "expected_peg_delta", "expected_pegy", "expected_pegy_delta"),
    [
        (0.99, 1.19, "0.99", "🟢🟢🟢", "1.19", "🟢🟢🟢"),
        (1.0, 1.2, "1.00", None, "1.20", None),
        (2.5, 2.5, "2.50", "🔴🔴🔴", "2.50", "🔴🔴🔴"),
        (None, 0.0, "N/A", None, "N/A", None),
        (-1.0, -2.0, "N/A", None, "N/A", None),
    ],
    ids=["good", "threshold-boundary", "red", "missing-and-zero", "negative"],
)
def test_analyst_ratio_cards_preserve_formatting_thresholds_and_na(
    monkeypatch: pytest.MonkeyPatch,
    peg: float | None,
    pegy: float | None,
    expected_peg: str,
    expected_peg_delta: str | None,
    expected_pegy: str,
    expected_pegy_delta: str | None,
) -> None:
    _capture_charts(monkeypatch)
    metrics: dict[str, tuple[str, str | None]] = {}

    def capture_metric(label: str, value: str, **kwargs: Any) -> None:
        metrics[label] = (value, kwargs.get("delta"))

    monkeypatch.setattr(stock_detail.st, "metric", capture_metric)
    prices = pl.DataFrame(
        {
            "forward_pe": [18.0],
            "pe_ratio": [20.0],
            "implied_eps_growth": [0.1],
            "peg_ratio": [peg],
            "pegy_ratio": [pegy],
        }
    )
    stock = StockData(
        ticker="TEST",
        prices=prices,
        fundamentals=pl.DataFrame(),
        metadata={"number_of_analyst_opinions": "7"},
    )

    stock_detail.render_analyst_metrics(stock)

    assert metrics["PEG Ratio"] == (expected_peg, expected_peg_delta)
    assert metrics["PEGY Ratio"] == (expected_pegy, expected_pegy_delta)


def test_price_history_lookbacks_anchor_to_sidebar_end_and_clamp() -> None:
    leap_end = date(2024, 2, 29)
    historical_end = date(2022, 6, 15)

    assert resolve_price_history_start("3Y", date(2020, 1, 1), leap_end) == date(2021, 2, 28)
    assert resolve_price_history_start("5Y", date(2018, 1, 1), leap_end) == date(2019, 2, 28)
    assert resolve_price_history_start("3Y", date(2022, 1, 1), leap_end) == date(2022, 1, 1)
    assert resolve_price_history_start("Max", date(2022, 1, 1), leap_end) is None
    assert resolve_price_history_start("1M", date(2020, 1, 1), historical_end) == date(2022, 5, 15)
    assert resolve_price_history_start("6M", date(2020, 1, 1), historical_end) == date(2021, 12, 11)
    assert resolve_price_history_start("YTD", date(2020, 1, 1), historical_end) == date(2021, 6, 8)
    assert resolve_price_history_start("1M", date(2022, 6, 1), historical_end) == date(2022, 6, 1)


def test_asset_detail_eur_prices_use_fourteen_day_fx_and_preserve_gaps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    figures, _ = _capture_charts(monkeypatch)
    metrics: dict[str, str] = {}
    infos: list[str] = []
    monkeypatch.setattr(
        stock_detail.st,
        "metric",
        lambda label, value, **kwargs: metrics.__setitem__(label, value),
    )
    monkeypatch.setattr(stock_detail.st, "info", infos.append)
    prices = pl.DataFrame(
        {
            "ticker": ["TEST", "TEST", "EURJPY=X"],
            "date": [date(2026, 1, 15), date(2026, 1, 20), date(2026, 1, 5)],
            "currency": ["JPY"] * 3,
            "open": [14_900.0, 14_900.0, 150.0],
            "high": [15_100.0, 15_100.0, 150.0],
            "low": [14_800.0, 14_800.0, 150.0],
            "close": [15_000.0, 15_000.0, 150.0],
            "volume": [1_000.0, 1_000.0, 0.0],
            "market_cap": [15_000_000.0, 15_000_000.0, None],
        }
    )
    engine = FXEngine(prices)
    asset_prices = prices.filter(pl.col("ticker") == "TEST")

    stock_detail.render_latest_price_info(asset_prices.head(1), engine)
    stock_detail.render_price_chart(
        asset_prices,
        "TEST",
        simple_display_mode=True,
        fx_engine=engine,
    )

    assert metrics["Latest Close (EUR)"] == "100.00 €"
    assert len(figures) == 1
    closing_price = next(trace for trace in figures[0].data if trace.name == "Closing Price")
    assert list(closing_price.y)[0] == pytest.approx(100.0)
    assert math.isnan(list(closing_price.y)[1])
    assert figures[0].layout.yaxis.title.text == "Price (€)"

    stock_detail.render_price_chart(
        asset_prices,
        "TEST",
        simple_display_mode=True,
        fx_engine=engine,
        start_date=date(2026, 1, 20),
    )

    assert len(figures) == 1
    assert len(infos) == 1
    assert "No valid EUR price data" in infos[0]
    assert "14 calendar days" in infos[0]


def test_market_cap_eur_history_preserves_native_fx_and_share_gaps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prices = pl.DataFrame(
        {
            "ticker": ["TEST", "TEST", "TEST", "TEST", "EURUSD=X", "EURUSD=X"],
            "date": [
                date(2026, 1, 15),
                date(2026, 1, 16),
                date(2026, 1, 17),
                date(2026, 2, 1),
                date(2026, 1, 15),
                date(2026, 1, 17),
            ],
            "currency": ["USD"] * 6,
            "market_cap": [100.0, None, 300.0, 400.0, None, None],
            "close": [10.0, 10.0, 10.0, 10.0, 1.25, 1.25],
        }
    )
    engine = FXEngine(prices)
    history = prepare_market_cap_history(prices.filter(pl.col("ticker") == "TEST"), engine)

    assert history["market_cap"].to_list() == [100.0, None, 300.0, 400.0]
    eur_values = history["market_cap_EUR"].to_list()
    assert eur_values[0] == pytest.approx(80.0)
    assert eur_values[1] is None
    assert eur_values[2] == pytest.approx(240.0)
    assert eur_values[3] is None
    assert "14 calendar days" in history["market_cap_EUR_reason"].to_list()[3]

    figures: list[Any] = []
    monkeypatch.setattr(stock_detail.st, "plotly_chart", lambda fig, **kwargs: figures.append(fig))
    monkeypatch.setattr(stock_detail.st, "caption", lambda *args, **kwargs: None)
    stock_detail.render_market_cap_chart(
        history,
        "TEST",
        "USD",
        use_euro=True,
        use_log=True,
    )

    assert len(figures) == 1
    trace = figures[0].data[0]
    assert trace.connectgaps is False
    trace_values = list(trace.y)
    assert trace_values[0] == pytest.approx(80.0)
    assert math.isnan(trace_values[1])
    assert trace_values[2] == pytest.approx(240.0)
    assert figures[0].layout.yaxis.type == "log"


def test_market_cap_empty_projection_has_schema_and_info_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    empty_fx_prices = pl.DataFrame(
        schema={"ticker": pl.String, "date": pl.Date, "close": pl.Float64}
    )
    empty = prepare_market_cap_history(pl.DataFrame(), FXEngine(empty_fx_prices))
    assert empty.schema == MARKET_CAP_HISTORY_SCHEMA

    infos: list[str] = []
    monkeypatch.setattr(stock_detail.st, "info", infos.append)
    monkeypatch.setattr(stock_detail.st, "caption", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        stock_detail.st,
        "plotly_chart",
        lambda *args, **kwargs: pytest.fail("empty market cap must not render a chart"),
    )
    stock_detail.render_market_cap_chart(
        empty,
        "TEST",
        "USD",
        use_euro=True,
        use_log=False,
    )

    assert infos == ["No valid market cap data in the selected window."]
