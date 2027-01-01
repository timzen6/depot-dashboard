from contextlib import nullcontext
from datetime import date, timedelta
from typing import Any

import polars as pl
import pytest

from src.analysis.fx import FXEngine
from src.analysis.timing import (
    TACTICAL_CLASSES,
    VALUATION_CLASSES,
    classify_percentile,
    classify_z_score,
    summarize_timing,
)
from src.analysis.valuation_baseline import empty_baseline
from src.app.logic import data_loader
from src.app.logic import entry as entry_logic
from src.app.logic.screener import latest_screener_fundamentals, prepare_screener_snapshot
from src.app.logic.stock_detail import aggregate_yearly_price_metrics
from src.app.views import entry as entry_view
from src.app.views import screener as screener_view
from src.app.views import stock_detail as stock_detail_view
from src.app.views.colors import SCREENER_VALUATION_COLORS
from src.research.context import build_stock_context
from src.research.dataset import MarketDataset
from tests.app_harness import SCREENER_COLUMNS


def make_model_reference(**overrides: Any) -> dict[str, Any]:
    reference: dict[str, Any] = {
        "ticker": "TEST",
        "as_of_date": date(2026, 1, 8),
        "p20": 18.0,
        "p35": 19.0,
        "p50": 20.0,
        "p65": 22.0,
        "p80": 24.0,
        "model_p50": 20.0,
        "observation_count": 36,
        "first_observation_date": date(2024, 1, 31),
        "last_observation_date": date(2026, 1, 8),
        "report_count": 3,
    }
    reference.update(overrides)
    return reference


def make_usd_engine(rates: list[tuple[date, float | None]]) -> FXEngine:
    df_rates = pl.DataFrame(
        {
            "ticker": ["EURUSD=X"] * len(rates),
            "date": [rate_date for rate_date, _ in rates],
            "close": [rate for _, rate in rates],
        },
        schema_overrides={"date": pl.Date, "close": pl.Float64},
    )
    return FXEngine(df_rates)


def test_strict_scalar_eur_and_seven_day_boundary() -> None:
    engine = make_usd_engine([(date(2026, 1, 1), 1.25)])

    assert engine.convert_amount(100.0, date(2026, 1, 8), "EUR", strict=True) == (
        100.0,
        None,
    )
    assert engine.convert_amount(100.0, date(2026, 1, 8), "USD", strict=True) == (
        80.0,
        None,
    )

    value, reason = engine.convert_amount(100.0, date(2026, 1, 9), "USD", strict=True)
    assert value is None
    assert reason is not None
    assert "stale FX rate" in reason
    assert "7 calendar days" in reason


def test_strict_scalar_missing_date_rate_and_no_future_lookup() -> None:
    engine = make_usd_engine([(date(2026, 1, 10), 1.25)])

    value, reason = engine.convert_amount(100.0, None, "USD", strict=True)
    assert value is None
    assert reason == "missing date for FX conversion"

    value, reason = engine.convert_amount(100.0, date(2026, 1, 9), "USD", strict=True)
    assert value is None
    assert reason is not None
    assert "missing FX rate" in reason

    missing_series = make_usd_engine([])
    value, reason = missing_series.convert_amount(100.0, date(2026, 1, 9), "USD", strict=True)
    assert value is None
    assert reason == "missing FX rate series for USD/EUR"


@pytest.mark.parametrize("currency", ["AUD", "CNY", "INR", "KRW", "SAR"])
def test_strict_scalar_unsupported_currencies(currency: str) -> None:
    engine = make_usd_engine([])

    value, reason = engine.convert_amount(100.0, date(2026, 1, 8), currency, strict=True)

    assert value is None
    assert reason is not None
    assert f"unsupported currency {currency}" in reason


def test_strict_scalar_null_currency_returns_reason() -> None:
    engine = make_usd_engine([])

    value, reason = engine.convert_amount(100.0, date(2026, 1, 8), None, strict=True)

    assert value is None
    assert reason == "missing source currency"


@pytest.mark.parametrize(
    ("rate", "expected_reason"),
    [
        (None, "missing FX rate"),
        (0.0, "invalid FX rate"),
        (-1.0, "invalid FX rate"),
        (float("nan"), "invalid FX rate"),
        (float("inf"), "invalid FX rate"),
    ],
)
def test_strict_scalar_rejects_missing_and_invalid_rates(
    rate: float | None, expected_reason: str
) -> None:
    engine = make_usd_engine([(date(2026, 1, 1), rate)])

    value, reason = engine.convert_amount(100.0, date(2026, 1, 2), "USD", strict=True)

    assert value is None
    assert reason is not None
    assert expected_reason in reason


def test_strict_vector_preserves_rows_native_values_and_reasons() -> None:
    engine = make_usd_engine([(date(2026, 1, 1), 1.25)])
    assets = pl.DataFrame(
        {
            "ticker": ["A", "B", "C", "D", "E", "F", "G", "H"],
            "date": [
                date(2026, 1, 8),
                date(2026, 1, 9),
                date(2026, 1, 8),
                date(2026, 1, 8),
                None,
                date(2025, 12, 31),
                date(2026, 1, 8),
                date(2026, 1, 8),
            ],
            "currency": ["USD", "USD", "AUD", "EUR", "USD", "USD", "CHF", None],
            "close": [100.0, 200.0, 300.0, 400.0, 500.0, 600.0, 700.0, 800.0],
        },
        schema_overrides={"date": pl.Date, "currency": pl.String},
    )

    result = engine.convert_to_target(assets, "close", "currency", strict=True)

    assert result.height == assets.height
    assert result["ticker"].to_list() == assets["ticker"].to_list()
    assert result["close"].to_list() == assets["close"].to_list()
    assert result["currency"].to_list() == assets["currency"].to_list()
    assert result["close_EUR"].to_list()[:4] == pytest.approx([80.0, None, None, 400.0])
    assert result["close_EUR"].to_list()[4:] == [None, None, None, None]

    reasons = result["close_EUR_reason"].to_list()
    assert reasons[0] is None
    assert "stale FX rate" in reasons[1]
    assert "unsupported currency AUD" in reasons[2]
    assert reasons[3] is None
    assert reasons[4] == "missing date for FX conversion"
    assert "missing FX rate" in reasons[5]
    assert reasons[6] == "missing FX rate series for CHF/EUR"
    assert reasons[7] == "missing source currency"


def test_strict_vector_rejects_invalid_rates_without_native_fallback() -> None:
    assets = pl.DataFrame(
        {
            "ticker": ["A"],
            "date": [date(2026, 1, 2)],
            "currency": ["USD"],
            "close": [100.0],
            "sma_50": [90.0],
        }
    )

    for rate, expected_reason in [
        (None, "missing FX rate"),
        (0.0, "invalid FX rate"),
        (-1.0, "invalid FX rate"),
        (float("nan"), "invalid FX rate"),
        (float("inf"), "invalid FX rate"),
    ]:
        engine = make_usd_engine([(date(2026, 1, 1), rate)])
        result = engine.convert_multiple_to_target(
            assets, ["close", "sma_50"], "currency", strict=True
        )

        assert result.height == 1
        assert result["close"].item() == 100.0
        assert result["sma_50"].item() == 90.0
        assert result["close_EUR"].item() is None
        assert result["sma_50_EUR"].item() is None
        assert expected_reason in result["close_EUR_reason"].item()
        assert expected_reason in result["sma_50_EUR_reason"].item()


def test_strict_vector_does_not_use_future_rates() -> None:
    engine = make_usd_engine([(date(2026, 1, 10), 1.25)])
    assets = pl.DataFrame(
        {
            "ticker": ["A"],
            "date": [date(2026, 1, 9)],
            "currency": ["USD"],
            "close": [100.0],
        }
    )

    result = engine.convert_to_target(assets, "close", "currency", strict=True)

    assert result["close_EUR"].item() is None
    assert "missing FX rate" in result["close_EUR_reason"].item()


def test_non_strict_contract_keeps_legacy_native_fallback() -> None:
    engine = make_usd_engine([(date(2026, 1, 1), 1.25)])
    assets = pl.DataFrame(
        {
            "ticker": ["A", "B"],
            "date": [date(2026, 1, 9), date(2026, 1, 9)],
            "currency": ["USD", "AUD"],
            "close": [100.0, 300.0],
        }
    )

    result = engine.convert_to_target(assets, "close", "currency").sort("ticker")

    assert result["close_EUR"].to_list() == pytest.approx([80.0, 300.0])
    assert "close_EUR_reason" not in result.columns
    assert engine.convert_amount(100.0, date(2026, 1, 9), "AUD") == 100.0
    assert engine.convert_amount(100.0, date(2026, 1, 9), "USD") == 80.0


def test_non_strict_missing_date_preserves_legacy_early_returns() -> None:
    engine = make_usd_engine([(date(2026, 1, 1), 1.25)])

    assert engine.convert_amount(100.0, None, "EUR", strict=False) == 100.0
    assert engine.convert_amount(100.0, None, "AUD", strict=False) == 100.0


def make_entry_prices() -> tuple[pl.DataFrame, pl.DataFrame]:
    dates = [date(2023, 1, 1) + timedelta(days=i) for i in range(400)]
    closes = [100.0 + (i % 17) * 0.75 + (i // 17) * 0.08 for i in range(400)]
    assets = pl.DataFrame(
        {
            "ticker": ["TEST"] * len(dates),
            "date": dates,
            "currency": ["USD"] * len(dates),
            "close": closes,
            "low": [close - 2.0 for close in closes],
        }
    )
    rates = pl.DataFrame(
        {
            "ticker": ["EURUSD=X"] * len(dates),
            "date": dates,
            "close": [1.25] * len(dates),
        }
    )
    return assets, rates


def test_llm_timing_export_keeps_only_shared_fx_reason() -> None:
    assets, rates = make_entry_prices()
    data = MarketDataset(
        prices=assets,
        fundamentals=pl.DataFrame(),
        metadata=pl.DataFrame(),
    )

    export = build_stock_context(data, FXEngine(rates), ["TEST"], ["timing"])["timing"]

    assert "close_EUR_reason" in export["columns"]
    assert "sma_50_EUR_reason" not in export["columns"]
    assert "sma_200_EUR_reason" not in export["columns"]


def test_entry_empty_price_selection_returns_empty_status_and_limits() -> None:
    empty_prices = pl.DataFrame(
        schema={
            "ticker": pl.String,
            "date": pl.Date,
            "close": pl.Float64,
            "dist_200_pct": pl.Float64,
            "z_score": pl.Float64,
            "vola_annual_pct": pl.Float64,
        },
    )

    status, corridors = entry_logic.prepare_ticker_status(
        summarize_timing(empty_prices), ["MISSING"], pl.DataFrame()
    )
    limits = entry_logic.calculate_limit_recommendation_data(empty_prices, status, ["MISSING"])

    assert status.is_empty()
    assert limits.is_empty()
    assert corridors == {"MISSING": (None, None)}


def test_stock_selection_price_filter_is_entry_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    metadata = pl.DataFrame(
        [
            {
                "ticker": "AIA.HK",
                "asset_type": "stock",
                "sector": "Insurance",
                "country": "Hong Kong",
                "name": "AIA",
                "display_name": None,
                "short_name": "AIA",
                "forward_pe": None,
            },
            {
                "ticker": "MSFT",
                "asset_type": "stock",
                "sector": "Technology",
                "country": "United States",
                "name": "Microsoft",
                "display_name": None,
                "short_name": "Microsoft",
                "forward_pe": 25.0,
            },
        ],
        schema_overrides={
            "display_name": pl.String,
            "short_name": pl.String,
            "forward_pe": pl.Float64,
        },
    )
    data = MarketDataset(
        prices=pl.DataFrame({"ticker": ["MSFT"]}),
        fundamentals=pl.DataFrame(),
        metadata=metadata,
    )
    frames = []

    def capture_dataframe(frame, *args, **kwargs) -> None:
        frames.append((frame, kwargs))

    monkeypatch.setattr(entry_view.st, "dataframe", capture_dataframe)
    monkeypatch.setattr(entry_view.st, "session_state", {})

    entry_view.render_stock_selection(data, None)
    for reason in [None, "stale FX rate"]:
        entry_view.render_stock_selection(
            data,
            None,
            latest_prices=pl.DataFrame(
                {
                    "ticker": ["MSFT"],
                    "display_price": [400.0],
                    "display_currency": ["EUR"],
                    "price_fx_reason": [reason],
                }
            ),
        )

    assert set(frames[0][0]["ticker"]) == {"AIA.HK", "MSFT"}
    assert frames[1][0]["ticker"].to_list() == ["MSFT"]
    assert "price_fx_reason" not in frames[1][1]["column_order"]
    assert "price_fx_reason" in frames[2][1]["column_order"]


def test_entry_status_and_limit_reason_columns_are_conditional(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    column_orders = []
    monkeypatch.setattr(
        entry_view.st,
        "dataframe",
        lambda *args, **kwargs: column_orders.append(kwargs["column_order"]),
    )
    monkeypatch.setattr(entry_view.st, "caption", lambda *args, **kwargs: None)

    for reason in [None, "stale FX rate"]:
        status = pl.DataFrame(
            {
                "ticker": ["TEST"],
                "price": [100.0],
                "price_currency": ["EUR"],
                "price_fx_reason": [reason],
                "draw_down_pct": [5.0],
                "trend_dist": [2.0],
                "valuation_rank": [0.5],
                "z_score": [0.2],
                "vola_annual_pct": [20.0],
            }
        )
        entry_view.render_tactic_strategic_overview_table(status)

        limits = pl.DataFrame({"fx_reason": [reason]})
        limit_columns = entry_view.limit_table_column_order(limits)
        if reason is None:
            assert "fx_reason" not in limit_columns
        else:
            assert "fx_reason" in limit_columns

    assert "price_fx_reason" not in column_orders[0]
    assert "price_fx_reason" in column_orders[1]


def test_entry_eur_native_toggle_preserves_timing_and_limit_percentages() -> None:
    assets, rates = make_entry_prices()
    engine = FXEngine(rates)
    local_metrics = entry_logic.calculate_volatility_metrics(assets, 5, ["TEST"])
    converted = engine.convert_multiple_to_target(
        local_metrics, ["close", "sma_200", "sma_50"], "currency", strict=True
    )

    timing = summarize_timing(local_metrics)
    status_eur, corridors_eur = entry_logic.prepare_ticker_status(
        timing, ["TEST"], entry_logic.prepare_latest_price_display(assets, engine, True)
    )
    status_native, corridors_native = entry_logic.prepare_ticker_status(
        timing, ["TEST"], entry_logic.prepare_latest_price_display(assets, engine, False)
    )

    for column in ["z_score", "trend_dist", "valuation_rank", "draw_down_pct"]:
        assert status_eur[column].item() == pytest.approx(status_native[column].item())
    assert corridors_eur == corridors_native
    assert status_eur["price_currency"].item() == "EUR"
    assert status_native["price_currency"].item() == "USD"
    assert status_eur["price"].item() == pytest.approx(status_native["price"].item() / 1.25)

    limits_eur = entry_logic.calculate_limit_recommendation_data(
        converted, status_eur, ["TEST"], show_in_eur=True
    )
    limits_native = entry_logic.calculate_limit_recommendation_data(
        converted, status_native, ["TEST"], show_in_eur=False
    )
    assert limits_eur["z_score"].item() == pytest.approx(limits_native["z_score"].item())
    assert limits_eur["valuation_rank"].item() == pytest.approx(
        limits_native["valuation_rank"].item()
    )
    for column in ["safe", "balanced", "aggressive"]:
        eur_display = limits_eur[column].item()
        native_display = limits_native[column].item()
        assert eur_display.split(" (-")[1] == native_display.split(" (-")[1]
        assert eur_display.split(" ")[0] != native_display.split(" ")[0]


def test_entry_strict_eur_gap_is_na_and_native_timing_remains_available() -> None:
    assets, _ = make_entry_prices()
    engine = make_usd_engine([(date(2023, 1, 1), 1.25)])
    local_metrics = entry_logic.calculate_volatility_metrics(assets, 5, ["TEST"])
    converted = engine.convert_multiple_to_target(
        local_metrics, ["close", "sma_200", "sma_50"], "currency", strict=True
    )

    timing = summarize_timing(local_metrics)
    status_eur, _ = entry_logic.prepare_ticker_status(
        timing, ["TEST"], entry_logic.prepare_latest_price_display(assets, engine, True)
    )
    status_native, _ = entry_logic.prepare_ticker_status(
        timing, ["TEST"], entry_logic.prepare_latest_price_display(assets, engine, False)
    )
    limits_eur = entry_logic.calculate_limit_recommendation_data(
        converted, status_eur, ["TEST"], show_in_eur=True
    )
    limits_native = entry_logic.calculate_limit_recommendation_data(
        converted, status_native, ["TEST"], show_in_eur=False
    )

    assert status_eur["price"].item() is None
    assert "stale FX rate" in status_eur["price_fx_reason"].item()
    assert status_native["price"].item() is not None
    assert status_eur["z_score"].item() == pytest.approx(status_native["z_score"].item())
    assert limits_eur["current"].item() == "N/A"
    assert limits_eur["safe"].item() == "N/A"
    assert "stale FX rate" in limits_eur["fx_reason"].item()
    assert limits_native["current"].item() != "N/A"
    assert limits_native["safe"].item() != "N/A"


def test_latest_selector_price_honors_display_currency_and_strict_gaps() -> None:
    assets, rates = make_entry_prices()
    engine = FXEngine(rates)

    eur = entry_logic.prepare_latest_price_display(assets, engine, show_in_eur=True)
    native = entry_logic.prepare_latest_price_display(assets, engine, show_in_eur=False)

    assert eur["display_currency"].item() == "EUR"
    assert eur["display_price"].item() == pytest.approx(native["display_price"].item() / 1.25)
    assert native["display_currency"].item() == "USD"

    stale_engine = make_usd_engine([(date(2023, 1, 1), 1.25)])
    stale = entry_logic.prepare_latest_price_display(assets, stale_engine, show_in_eur=True)
    assert stale["display_price"].item() is None
    assert "stale FX rate" in stale["price_fx_reason"].item()


def test_entry_corridor_plots_percentage_points_without_extra_scaling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    figures = []

    def capture_figure(fig, **kwargs) -> None:
        figures.append(fig)

    monkeypatch.setattr(entry_view.st, "plotly_chart", capture_figure)
    prices = pl.DataFrame(
        {
            "ticker": ["TEST", "TEST"],
            "date": [date(2026, 1, 1), date(2026, 1, 2)],
            "currency": ["USD", "USD"],
            "close": [100.0, 110.0],
            "close_EUR": [80.0, 88.0],
            "sma_50": [95.0, 96.0],
            "sma_50_EUR": [76.0, 76.8],
            "sma_200": [90.0, 91.0],
            "sma_200_EUR": [72.0, 72.8],
            "dist_200_pct": [5.0, 5.0],
        }
    )

    entry_view.render_trend_analysis_charts(
        prices,
        ["TEST"],
        {"TEST": (-5.0, 5.0)},
        show_in_eur=True,
    )

    assert len(figures) == 1
    figure = figures[0]
    corridor = next(trace for trace in figure.data if trace.name == "Dist to SMA200 %")
    close = next(trace for trace in figure.data if trace.name == "Close")
    assert list(corridor.y) == [5.0, 5.0]
    assert list(close.y) == [80.0, 88.0]
    assert sorted(shape.y0 for shape in figure.layout.shapes) == [-5.0, 0.0, 5.0]


def test_latest_screener_fundamentals_empty_preserves_growth_types() -> None:
    result = latest_screener_fundamentals(pl.DataFrame())

    assert result.is_empty()
    assert result.schema["revenue_growth"] == pl.Float64
    assert result.schema["revenue_growth_5y_avg"] == pl.Float64


def test_screener_strict_eur_gap_keeps_native_currency_and_nulls_valuation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prices = pl.DataFrame(
        [
            {
                "ticker": "TEST",
                "date": date(2026, 1, 8),
                "currency": "AUD",
                "close": 100.0,
                "market_cap": 100_000_000_000.0,
                "dividend_yield": 0.01,
                "fcf_yield": 0.05,
                "pe_ratio": 20.0,
                "data_lag_days": 5,
                "peg_ratio": 1.0,
                "pegy_ratio": 1.5,
            }
        ]
    )
    fundamentals = pl.DataFrame(
        [
            {
                "ticker": "TEST",
                "report_date": date(2025, 12, 31),
                "ebit": -20.0,
                "net_debt": 40.0,
                "free_cash_flow": -100.0,
                "roce": 0.10,
                "ebit_margin": 0.20,
                "net_debt_to_ebit": 1.0,
                "revenue_growth": 0.05,
                "revenue_growth_5y_avg": 0.04,
                "total_payout_ratio": 0.50,
                "cash_conversion_ratio": 1.0,
            }
        ]
    )
    metadata = pl.DataFrame(
        [
            {
                "ticker": "TEST",
                "name": "Test Corp",
                "info": "Australia Technology",
                "forward_pe": 18.0,
            }
        ]
    )

    snapshot = prepare_screener_snapshot(
        prices,
        fundamentals,
        metadata,
        FXEngine(prices),
        empty_baseline(),
        pl.DataFrame(),
    )
    row = snapshot.row(0, named=True)

    assert row["close"] is None
    assert row["close_30d"] == [None]
    assert row["currency"] == "AUD"
    assert row["market_cap"] == 100_000_000_000.0
    assert row["market_cap_EUR"] is None
    assert row["pe_status"] == row["fcf_status"] == "neutral"
    assert row["forward_pe"] == 18.0
    assert row["median_pe"] is None
    assert row["ebit_margin"] == 20.0
    assert row["revenue_growth"] == 5.0
    assert row["revenue_growth_5y_avg"] == 4.0
    assert row["total_payout_ratio"] is None
    assert row["net_debt_to_ebit"] is None
    assert row["pe_current_eligible"] is False
    assert row["pe_model_reliable"] is False
    assert row["fcf_current_eligible"] is False
    assert row["fcf_model_reliable"] is False
    assert all(row[f"pe_{quantile}"] is None for quantile in ("p20", "p35", "p50", "p65", "p80"))
    assert "unsupported currency AUD" in row["close_fx_reason"]
    assert {"fair_value", "fair_value_EUR", "fair_value_EUR_reason", "upside"}.isdisjoint(
        snapshot.columns
    )

    rendered = []

    def capture_dataframe(frame: Any, *args: Any, **kwargs: Any) -> None:
        rendered.append((frame, kwargs))

    monkeypatch.setattr(screener_view.st, "dataframe", capture_dataframe)
    monkeypatch.setattr(screener_view.st, "session_state", {})
    screener_view.render_stats_table(snapshot)
    clean_snapshot = snapshot.with_columns(pl.lit(None, dtype=pl.String).alias("close_fx_reason"))
    screener_view.render_stats_table(clean_snapshot)

    expected = SCREENER_COLUMNS
    with_reason = expected[:2] + ["close_fx_reason"] + expected[2:]
    assert rendered[0][0].data.columns.tolist() == with_reason
    assert rendered[0][1]["column_order"] == with_reason
    assert rendered[1][0].data.columns.tolist() == expected
    assert rendered[1][1]["column_order"] == expected


@pytest.mark.parametrize(
    ("value", "quantiles", "lower_is_better", "expected_band"),
    [
        (18.0, (18.0, 19.0, 20.0, 22.0, 24.0), True, 0),
        (19.0, (18.0, 19.0, 20.0, 22.0, 24.0), True, 1),
        (20.0, (18.0, 19.0, 20.0, 22.0, 24.0), True, 2),
        (22.0, (18.0, 19.0, 20.0, 22.0, 24.0), True, 2),
        (23.0, (18.0, 19.0, 20.0, 22.0, 24.0), True, 3),
        (24.0, (18.0, 19.0, 20.0, 22.0, 24.0), True, 3),
        (25.0, (18.0, 19.0, 20.0, 22.0, 24.0), True, 4),
        (5.0, (3.0, 3.5, 4.0, 4.5, 5.0), False, 0),
        (4.5, (3.0, 3.5, 4.0, 4.5, 5.0), False, 1),
        (4.0, (3.0, 3.5, 4.0, 4.5, 5.0), False, 2),
        (3.5, (3.0, 3.5, 4.0, 4.5, 5.0), False, 2),
        (3.25, (3.0, 3.5, 4.0, 4.5, 5.0), False, 3),
        (3.0, (3.0, 3.5, 4.0, 4.5, 5.0), False, 3),
        (2.99, (3.0, 3.5, 4.0, 4.5, 5.0), False, 4),
    ],
)
def test_screener_five_level_color_scale(
    value: float,
    quantiles: tuple[float, ...],
    lower_is_better: bool,
    expected_band: int,
) -> None:
    style = screener_view.color_screener_valuation(
        value,
        "elevated",
        True,
        True,
        quantiles,
        lower_is_better=lower_is_better,
    )

    if expected_band == 2:
        assert style == ""
    else:
        assert f"background-color: {SCREENER_VALUATION_COLORS[expected_band]}" in style


@pytest.mark.parametrize(
    ("value", "status", "current_eligible", "model_reliable", "quantiles"),
    [
        (20.0, "neutral", True, True, (18.0, 19.0, 20.0, 22.0, 24.0)),
        (20.0, None, True, True, (18.0, 19.0, 20.0, 22.0, 24.0)),
        (20.0, "good", False, True, (18.0, 19.0, 20.0, 22.0, 24.0)),
        (20.0, "good", True, False, (18.0, 19.0, 20.0, 22.0, 24.0)),
        (None, "good", True, True, (18.0, 19.0, 20.0, 22.0, 24.0)),
        (float("nan"), "good", True, True, (18.0, 19.0, 20.0, 22.0, 24.0)),
        (20.0, "good", True, True, (18.0, None, 20.0, 22.0, 24.0)),
        (20.0, "good", True, True, (18.0, 18.0, 20.0, 22.0, 24.0)),
    ],
)
def test_screener_neutral_or_unreliable_baselines_have_no_fill(
    value: float | None,
    status: str | None,
    current_eligible: bool,
    model_reliable: bool,
    quantiles: tuple[float | None, ...],
) -> None:
    assert (
        screener_view.color_screener_valuation(
            value,
            status,
            current_eligible,
            model_reliable,
            quantiles,
            lower_is_better=True,
        )
        == ""
    )


def test_screener_restored_columns_styles_and_selected_details(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prices = pl.DataFrame(
        {
            "ticker": ["TEST"],
            "date": [date(2026, 1, 8)],
            "currency": ["USD"],
            "close": [100.0],
            "market_cap": [100_000_000_000.0],
        }
    )
    fundamentals = pl.DataFrame(
        [
            {
                "ticker": "TEST",
                "report_date": date(2025, 12, 31),
                "free_cash_flow": 100.0,
                "ebit": 200.0,
                "net_debt": 50.0,
                "roce": 0.15,
                "ebit_margin": 0.20,
                "revenue_growth": 0.12,
                "revenue_growth_5y_avg": 0.10,
                "total_payout_ratio": 0.50,
                "cash_conversion_ratio": 0.90,
            }
        ]
    )
    metadata = pl.DataFrame({"ticker": ["TEST"], "name": ["Test Corp"], "forward_pe": [18.0]})
    baseline_schema = empty_baseline().schema

    def baseline_row(**overrides: Any) -> dict[str, Any]:
        reference = make_model_reference(**overrides)
        return {column: reference.get(column) for column in baseline_schema}

    baselines = pl.DataFrame(
        [
            baseline_row(
                metric="pe_ratio",
                current_value=25.0,
                current_eligible=True,
                model_reliable=True,
                status="outside",
            ),
            baseline_row(
                metric="fcf_yield",
                current_value=0.05,
                p20=0.03,
                p35=0.035,
                p50=0.04,
                p65=0.045,
                p80=0.05,
                model_p50=0.04,
                current_eligible=True,
                model_reliable=True,
                status="good",
            ),
        ],
        schema=baseline_schema,
    )
    timing = pl.DataFrame({"ticker": ["TEST"], "valuation_rank": [0.5], "z_score": [0.0]})
    engine = make_usd_engine([(date(2026, 1, 8), 1.25)])

    snapshot = prepare_screener_snapshot(prices, fundamentals, metadata, engine, baselines, timing)
    row = snapshot.row(0, named=True)

    assert row["close"] == 80.0
    assert row["currency"] == "USD"
    assert row["market_cap"] == 100_000_000_000.0
    assert row["market_cap_EUR"] == 80_000_000_000.0
    assert row["median_pe"] == 20.0
    assert row["forward_pe"] == 18.0
    assert row["ebit_margin"] == 20.0
    assert row["revenue_growth"] == 12.0
    assert row["revenue_growth_5y_avg"] == 10.0
    assert [row[f"pe_{quantile}"] for quantile in ("p20", "p35", "p50", "p65", "p80")] == [
        18.0,
        19.0,
        20.0,
        22.0,
        24.0,
    ]
    assert [
        row[f"fcf_{quantile}"] for quantile in ("p20", "p35", "p50", "p65", "p80")
    ] == pytest.approx([3.0, 3.5, 4.0, 4.5, 5.0])
    assert row["pe_current_eligible"] is True
    assert row["pe_model_reliable"] is True
    assert row["fcf_current_eligible"] is True
    assert row["fcf_model_reliable"] is True

    unreliable_baselines = baselines.with_columns(
        pl.when(pl.col("metric") == "pe_ratio")
        .then(pl.lit(False))
        .otherwise(pl.col("model_reliable"))
        .alias("model_reliable")
    )
    unreliable = prepare_screener_snapshot(
        prices, fundamentals, metadata, engine, unreliable_baselines, timing
    )
    assert unreliable["median_pe"].item() is None

    rendered: list[tuple[Any, dict[str, Any]]] = []

    def capture_dataframe(frame: Any, *args: Any, **kwargs: Any) -> None:
        rendered.append((frame, kwargs))

    monkeypatch.setattr(screener_view.st, "dataframe", capture_dataframe)
    monkeypatch.setattr(screener_view.st, "session_state", {})
    screener_view.render_stats_table(snapshot)
    screener_view.render_selected_details(snapshot)

    comparison, comparison_kwargs = rendered[0]
    expected_columns = SCREENER_COLUMNS
    assert comparison.data.columns.tolist() == expected_columns
    assert comparison_kwargs["column_order"] == expected_columns
    assert comparison.data["valuation_badge"].tolist() == ["⚖️"]
    assert comparison.data["revenue_growth_5y_avg"].tolist() == [10.0]
    assert "revenue_growth" not in comparison.data.columns
    assert "tactical_badge" not in comparison.data.columns
    html = comparison.to_html()
    assert {color for color in SCREENER_VALUATION_COLORS if color and color in html} == {
        SCREENER_VALUATION_COLORS[0],
        SCREENER_VALUATION_COLORS[4],
    }
    assert [
        comparison_kwargs["column_config"][column]["label"]
        for column in comparison_kwargs["column_order"]
    ] == [
        "Name",
        "💶 Price (€)",
        "💰 P/E",
        "💰 Med P/E",
        "💰 Fwd P/E",
        "💰 FCF %",
        "💎 ROCE",
        "💎 EBIT %",
        "🚀 5Y Avg Growth",
        "⏱️ Valuation Class",
    ]

    details, details_kwargs = rendered[1]
    assert details.data.columns.tolist() == details_kwargs["column_order"]
    assert details.data["market_cap_EUR"].tolist() == [80_000_000_000.0]
    assert details.data["market_cap_EUR"].dtype.kind == "f"
    assert details.data["tactical_badge"].tolist() == ["⚖️"]
    assert details.data["revenue_growth"].tolist() == [12.0]
    assert details_kwargs["column_config"]["market_cap_EUR"]["type_config"]["format"] == "compact"
    assert [
        details_kwargs["column_config"][column]["label"]
        for column in details_kwargs["column_order"]
    ] == [
        "Ticker",
        "💶 Market Cap (EUR)",
        "⏱️ Tactical Class",
        "Revenue Growth (YoY)",
        "💸 Payout",
        "💧 Cash Conv.",
        "🏰 Debt/EBIT",
        "📈 30d (€)",
    ]


def test_timing_snapshot_guards_sparse_flat_and_nonfinite_series() -> None:
    assets, _ = make_entry_prices()
    invalid = assets.with_columns(
        pl.lit("INVALID").alias("ticker"),
        pl.when(pl.col("date") == pl.col("date").max())
        .then(float("inf"))
        .otherwise(pl.col("close"))
        .alias("close"),
    )
    prices = pl.concat(
        [
            assets,
            assets.head(49).with_columns(pl.lit("SHORT").alias("ticker")),
            assets.with_columns(pl.lit("FLAT").alias("ticker"), pl.lit(100.0).alias("close")),
            invalid,
        ]
    )
    series = entry_logic.calculate_timing_history(prices)
    assert "future_min_low" not in series.columns
    status = summarize_timing(series)
    for ticker in ("SHORT", "FLAT", "INVALID"):
        row = status.filter(pl.col("ticker") == ticker).row(0, named=True)
        assert row["z_score"] is None
        assert row["valuation_rank"] is None
    assert classify_percentile(0.5) == "⚖️ Typical Range"
    assert classify_z_score(0.0) == "⚖️ Typical Range"
    assert classify_z_score(float("nan")) == "— Unavailable"
    assert [(icon, label) for _, icon, label in VALUATION_CLASSES] == [
        ("💎", "Deep Pullback"),
        ("💶", "Pullback"),
        ("⚖️", "Typical Range"),
        ("⚡", "Extended"),
        ("🔥", "Overextended"),
    ]
    assert [(icon, label) for _, icon, label in TACTICAL_CLASSES] == [
        ("💎", "Oversold"),
        ("💶", "Pullback"),
        ("⚖️", "Typical Range"),
        ("⚡", "Extended"),
        ("🔥", "Overbought"),
    ]
    assert [icon for _, icon, _ in VALUATION_CLASSES] == [icon for _, icon, _ in TACTICAL_CLASSES]


def test_snapshot_cache_reuses_loaded_generation_and_refreshes_on_new_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assets, rates = make_entry_prices()
    metadata = pl.DataFrame(
        {
            "ticker": ["TEST"],
            "name": ["Test Corp"],
            "asset_type": ["stock"],
            "forward_pe": [18.0],
        }
    )
    data = MarketDataset(assets, pl.DataFrame(), metadata)
    engine = FXEngine(rates)
    timing_calls = []
    snapshot_calls = []

    def record_timing(frame: pl.DataFrame) -> pl.DataFrame:
        timing_calls.append(frame.height)
        return entry_logic.calculate_timing_history(frame)

    def record_snapshot(*args: Any) -> pl.DataFrame:
        snapshot_calls.append(True)
        return prepare_screener_snapshot(*args)

    monkeypatch.setattr(data_loader, "calculate_timing_history", record_timing)
    monkeypatch.setattr(data_loader, "prepare_screener_snapshot", record_snapshot)

    snapshot = data_loader.load_screener_snapshot(data.load_id, data, engine)
    timing = data_loader.load_latest_timing(data.load_id, data)
    assert snapshot["valuation_rank"].to_list() == timing["valuation_rank"].to_list()
    assert snapshot["z_score"].to_list() == timing["z_score"].to_list()
    assert data_loader.load_screener_snapshot(data.load_id, data, engine).equals(snapshot)
    assert timing_calls == [400]
    assert snapshot_calls == [True]

    refreshed = MarketDataset(assets.head(49), pl.DataFrame(), metadata)
    new_snapshot = data_loader.load_screener_snapshot(refreshed.load_id, refreshed, engine)
    assert new_snapshot["z_score"].item() is None
    assert timing_calls == [400, 49]
    assert snapshot_calls == [True, True]


@pytest.mark.parametrize(
    ("currency", "expected_reason"),
    [("AUD", "unsupported currency AUD"), (None, "missing source currency")],
)
def test_asset_detail_latest_prices_are_eur_first_with_native_fx_reason(
    currency: str | None,
    expected_reason: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    metrics = {}
    captions = []
    monkeypatch.setattr(
        stock_detail_view.st,
        "columns",
        lambda count: [nullcontext() for _ in range(count)],
    )

    def capture_metric(label, value, **kwargs) -> None:
        metrics[label] = value

    monkeypatch.setattr(stock_detail_view.st, "metric", capture_metric)
    monkeypatch.setattr(stock_detail_view.st, "caption", captions.append)
    prices = pl.DataFrame(
        [
            {
                "ticker": "TEST",
                "date": date(2026, 1, 8),
                "currency": currency,
                "close": 100.0,
                "open": 99.0,
                "high": 101.0,
                "low": 98.0,
                "volume": 1_000.0,
                "market_cap": 100_000_000_000.0,
            }
        ]
    )

    stock_detail_view.render_latest_price_info(prices, FXEngine(prices))

    assert metrics["Latest Close (EUR)"] == "N/A"
    assert metrics["Open (EUR)"] == "N/A"
    assert metrics["High (EUR)"] == "N/A"
    assert metrics["Low (EUR)"] == "N/A"
    assert metrics["All-Time High (EUR)"] == "N/A"
    assert metrics["Market Cap (EUR)"] == "N/A"
    assert any("Latest Close (native): 100.00" in caption for caption in captions)
    assert any("Market Cap (native): 100.00 B" in caption for caption in captions)
    assert sum(expected_reason in caption for caption in captions) == 1
    assert captions[-1].startswith("EUR values unavailable for")
    assert all(" | EUR unavailable:" not in caption for caption in captions)


def test_asset_detail_market_cap_shows_native_and_strict_eur(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    metrics = {}
    captions = []
    monkeypatch.setattr(
        stock_detail_view.st,
        "columns",
        lambda count: [nullcontext() for _ in range(count)],
    )
    monkeypatch.setattr(
        stock_detail_view.st,
        "metric",
        lambda label, value, **kwargs: metrics.__setitem__(label, value),
    )
    monkeypatch.setattr(stock_detail_view.st, "caption", captions.append)
    prices = pl.DataFrame(
        [
            {
                "ticker": "TEST",
                "date": date(2026, 1, 8),
                "currency": "USD",
                "close": 100.0,
                "open": 99.0,
                "high": 101.0,
                "low": 98.0,
                "volume": 1_000.0,
                "market_cap": 100_000_000_000.0,
            }
        ]
    )

    stock_detail_view.render_latest_price_info(prices, make_usd_engine([(date(2026, 1, 8), 1.25)]))

    assert metrics["Market Cap (EUR)"] == "80.00 B€"
    assert "Market Cap (native): 100.00 B$" in captions


def test_yearly_dividend_total_is_unavailable_when_any_fx_conversion_fails() -> None:
    prices = pl.DataFrame(
        {
            "date": [
                date(2025, 1, 1),
                date(2025, 6, 1),
                date(2026, 1, 1),
                date(2026, 6, 1),
            ],
            "close_EUR": [10.0, 11.0, 12.0, None],
            "volume": [100.0, 100.0, 100.0, 100.0],
            "dividend_EUR": [1.0, 2.0, 1.6, None],
            "dividend_EUR_reason": [None, None, None, "stale FX rate"],
            "fcf_yield": [0.05, 0.05, 0.04, 0.04],
            "dividend_yield": [0.01, 0.01, 0.02, 0.02],
            "pe_ratio": [20.0, 20.0, 21.0, 21.0],
            "diluted_average_shares": [100.0, 100.0, 100.0, 100.0],
        }
    )

    result = aggregate_yearly_price_metrics(prices)
    rows = {row["year"]: row for row in result.to_dicts()}

    assert rows[2025]["dividend_EUR"] == 3.0
    assert rows[2025]["dividend_fx_reason"] is None
    assert rows[2026]["dividend_EUR"] is None
    assert rows[2026]["dividend_fx_reason"] == "stale FX rate"
    assert rows[2026]["dividend_native_missing"] is False


def test_yearly_dividend_distinguishes_native_nulls_from_fx_failures() -> None:
    prices = pl.DataFrame(
        {
            "date": [
                date(2026, 1, 1),
                date(2026, 6, 1),
                date(2027, 1, 1),
                date(2027, 6, 1),
            ],
            "close_EUR": [12.0, 12.0, 13.0, 13.0],
            "volume": [100.0, 100.0, 100.0, 100.0],
            "dividend_EUR": [1.6, None, None, None],
            "dividend_EUR_reason": [None, None, None, None],
            "fcf_yield": [0.04, 0.04, 0.03, 0.03],
            "dividend_yield": [0.02, 0.02, 0.01, 0.01],
            "pe_ratio": [21.0, 21.0, 22.0, 22.0],
            "diluted_average_shares": [100.0, 100.0, 100.0, 100.0],
        }
    )

    result = aggregate_yearly_price_metrics(prices)
    rows = {row["year"]: row for row in result.to_dicts()}

    assert rows[2026]["dividend_EUR"] == 1.6
    assert rows[2026]["dividend_native_missing"] is False
    assert rows[2027]["dividend_EUR"] is None
    assert rows[2027]["dividend_native_missing"] is True
    assert rows[2027]["dividend_fx_reason"] is None


def test_fcf_chart_reports_strict_fx_gap_before_reading_latest_yield(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    warnings = []
    monkeypatch.setattr(stock_detail_view.st, "warning", warnings.append)
    monkeypatch.setattr(
        stock_detail_view.st,
        "plotly_chart",
        lambda *args, **kwargs: pytest.fail("chart should not render without EUR prices"),
    )
    prices = pl.DataFrame(
        {
            "ticker": ["TEST", "TEST"],
            "date": [date(2026, 1, 1), date(2026, 1, 2)],
            "currency": ["AUD", "AUD"],
            "close": [100.0, 101.0],
            "fcf_yield": [0.05, None],
        }
    )

    stock_detail_view.render_fcf_yield_chart(prices, "TEST", FXEngine(prices))

    assert len(warnings) == 1
    assert "No valid EUR price data" in warnings[0]
    assert "unsupported currency AUD" in warnings[0]


@pytest.mark.parametrize("latest_yield", [None, float("nan"), float("inf")])
def test_fcf_chart_marks_missing_or_nonfinite_latest_yield_na(
    latest_yield: float | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    figures = []
    monkeypatch.setattr(
        stock_detail_view.st,
        "plotly_chart",
        lambda fig, **kwargs: figures.append(fig),
    )
    prices = pl.DataFrame(
        {
            "ticker": ["TEST", "TEST"],
            "date": [date(2026, 1, 1), date(2026, 1, 2)],
            "currency": ["EUR", "EUR"],
            "close": [100.0, 101.0],
            "fcf_yield": [0.05, latest_yield],
        }
    )

    stock_detail_view.render_fcf_yield_chart(
        prices,
        "TEST",
        FXEngine(prices),
        use_log=False,
    )

    assert len(figures) == 1
    assert "Current: N/A" in figures[0].layout.title.text


def test_pe_chart_has_unlabeled_references_and_explainer_below(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    figures: list[Any] = []
    captions: list[str] = []
    render_order: list[str] = []

    def capture_chart(fig: Any, **kwargs: Any) -> None:
        figures.append(fig)
        render_order.append("chart")

    def capture_caption(text: str) -> None:
        captions.append(text)
        render_order.append("caption")

    monkeypatch.setattr(stock_detail_view.st, "plotly_chart", capture_chart)
    monkeypatch.setattr(stock_detail_view.st, "caption", capture_caption)
    prices = pl.DataFrame(
        {
            "date": [date(2026, 1, 1), date(2026, 1, 2)],
            "pe_ratio": [100.0, 200.0],
        }
    )

    stock_detail_view.render_pe_ratio_chart(
        prices,
        "TEST",
        start_date=date(2026, 1, 2),
        model_reference=make_model_reference(),
    )

    assert len(figures) == 1
    figure = figures[0]
    assert list(figure.data[0].y) == [200.0]
    assert sorted(shape.y0 for shape in figure.layout.shapes) == [18.0, 20.0, 24.0]
    assert not figure.layout.annotations
    assert captions == [
        "The dotted and dashed lines mark the model's P20, median (P50), and P80 "
        "P/E reference levels."
    ]
    assert render_order == ["chart", "caption"]


def test_fcf_chart_uses_shared_model_p50_and_places_caption_below(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    figures = []
    captions: list[str] = []
    render_order: list[str] = []

    def capture_chart(fig: Any, **kwargs: Any) -> None:
        figures.append(fig)
        render_order.append("chart")

    def capture_caption(text: str) -> None:
        captions.append(text)
        render_order.append("caption")

    monkeypatch.setattr(stock_detail_view.st, "plotly_chart", capture_chart)
    monkeypatch.setattr(stock_detail_view.st, "caption", capture_caption)
    prices = pl.DataFrame(
        {
            "ticker": ["TEST", "TEST"],
            "date": [date(2026, 1, 1), date(2026, 1, 2)],
            "currency": ["EUR", "EUR"],
            "close": [100.0, 101.0],
            "fcf_yield": [0.01, 0.09],
        }
    )
    reference = make_model_reference(
        p20=0.03,
        p35=0.035,
        p50=0.04,
        p65=0.045,
        p80=0.05,
        model_p50=0.04,
    )

    stock_detail_view.render_fcf_yield_chart(
        prices,
        "TEST",
        FXEngine(prices),
        use_log=False,
        model_reference=reference,
    )

    assert len(figures) == 1
    figure = figures[0]
    assert [shape.y0 for shape in figure.layout.shapes] == [4.0]
    assert any(
        "Current model P50 reference: 4.0%" in annotation.text
        for annotation in figure.layout.annotations
    )
    assert any("P20 3.0%" in caption and "P80 5.0%" in caption for caption in captions)
    assert render_order == ["chart", "caption"]


def test_simple_price_chart_does_not_require_or_plot_mechanical_fair_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    figures = []
    monkeypatch.setattr(
        stock_detail_view.st,
        "plotly_chart",
        lambda fig, **kwargs: figures.append(fig),
    )
    prices = pl.DataFrame(
        {
            "ticker": ["TEST", "TEST"],
            "date": [date(2026, 1, 1), date(2026, 1, 2)],
            "currency": ["EUR", "EUR"],
            "close": [100.0, 101.0],
        }
    )

    stock_detail_view.render_price_chart(
        prices,
        "TEST",
        simple_display_mode=True,
        fx_engine=FXEngine(prices),
        use_euro=False,
    )

    assert len(figures) == 1
    assert {trace.name for trace in figures[0].data} == {"Closing Price", "MA200"}
