"""High-signal boundaries for EUR-first valuation snapshots and scenario math."""

from datetime import date
from typing import Any

import polars as pl
import pytest

from src.analysis.fx import FXEngine
from src.analysis.valuation_baseline import BASELINE_SCHEMA
from src.app.logic.valuation_scenarios import (
    prepare_valuation_snapshot,
    solve_valuation_scenario,
)
from src.research.dataset import MarketDataset


def _baseline(
    ticker: str,
    metric: str,
    price_date: date,
    value: float | None,
    *,
    eligible: bool = True,
    flags: list[str] | None = None,
) -> dict[str, Any]:
    row: dict[str, Any] = {column: None for column in BASELINE_SCHEMA}
    row.update(
        ticker=ticker,
        metric=metric,
        price_date=price_date,
        current_value=value,
        current_source="TTM",
        current_eligible=eligible,
        diagnostic_flags=flags or [],
    )
    return row


def _data(
    *,
    ticker: str = "TEST",
    currency: str = "EUR",
    close: float = 100.0,
    price_date: date = date(2026, 1, 15),
    pe: float | None = 20.0,
    fcf: float | None = 0.05,
    pe_eligible: bool = True,
    fcf_eligible: bool = True,
    pe_flags: list[str] | None = None,
    fcf_flags: list[str] | None = None,
    fx_ticker: str | None = None,
    fx_date: date | None = None,
    fx_rate: float = 1.0,
) -> MarketDataset:
    rows: list[dict[str, Any]] = [
        {
            "ticker": ticker,
            "date": price_date,
            "close": close,
            "currency": currency,
            "forward_pe": 18.0,
        }
    ]
    if fx_ticker is not None and fx_date is not None:
        rows.append(
            {
                "ticker": fx_ticker,
                "date": fx_date,
                "close": fx_rate,
                "currency": currency,
                "forward_pe": None,
            }
        )
    baselines = [
        _baseline(
            ticker,
            "pe_ratio",
            price_date,
            pe,
            eligible=pe_eligible,
            flags=pe_flags,
        ),
        _baseline(
            ticker,
            "fcf_yield",
            price_date,
            fcf,
            eligible=fcf_eligible,
            flags=fcf_flags,
        ),
    ]
    return MarketDataset(
        prices=pl.DataFrame(rows, schema_overrides={"date": pl.Date}),
        fundamentals=pl.DataFrame(),
        metadata=pl.DataFrame({"ticker": [ticker], "forward_pe": [18.0]}),
        valuation_baselines=pl.DataFrame(baselines, schema=BASELINE_SCHEMA),
    )


def test_eur_round_trip_identity_and_signed_delta() -> None:
    data = _data()
    snapshot = prepare_valuation_snapshot(data, "TEST", FXEngine(data.prices))

    assert snapshot.close_eur == 100.0
    assert snapshot.implied_eps_eur == 5.0
    assert snapshot.implied_fcf_per_share_eur == 5.0
    assert snapshot.forward_pe == 18.0
    for mode, value in (("price_eur", 100.0), ("pe", 20.0), ("fcf_yield_pct", 5.0)):
        result = solve_valuation_scenario(snapshot, mode, value)
        assert result.target_price_eur == pytest.approx(100.0)
        assert result.delta_close_pct == pytest.approx(0.0)
        assert result.implied_pe == pytest.approx(20.0)
        assert result.implied_fcf_yield_pct == pytest.approx(5.0)

    above = solve_valuation_scenario(snapshot, "price_eur", 125.0)
    below = solve_valuation_scenario(snapshot, "pe", 16.0)
    assert above.delta_close_pct == pytest.approx(25.0)
    assert above.implied_pe == pytest.approx(25.0)
    assert above.implied_fcf_yield_pct == pytest.approx(4.0)
    assert below.target_price_eur == pytest.approx(80.0)
    assert below.delta_close_pct == pytest.approx(-20.0)


def test_jpy_uses_fourteen_day_fx_slack_and_native_reference() -> None:
    data = _data(
        ticker="JPY_TEST",
        currency="JPY",
        close=15_000.0,
        fx_ticker="EURJPY=X",
        fx_date=date(2026, 1, 1),
        fx_rate=150.0,
    )
    engine = FXEngine(data.prices)
    snapshot = prepare_valuation_snapshot(data, "JPY_TEST", engine)

    assert snapshot.close_eur == pytest.approx(100.0)
    assert snapshot.fx_rate_to_native == 150.0
    assert snapshot.fx_rate_date == date(2026, 1, 1)
    assert engine.convert_amount(15_000.0, date(2026, 1, 15), "JPY", strict=True)[0] is None
    assert engine.convert_amount(
        15_000.0,
        date(2026, 1, 15),
        "JPY",
        strict=True,
        max_staleness_days=14,
    ) == (pytest.approx(100.0), None)

    result = solve_valuation_scenario(snapshot, "pe", 25.0)
    assert result.target_price_eur == pytest.approx(125.0)
    assert result.target_price_native == pytest.approx(18_750.0)
    assert result.delta_close_pct == pytest.approx(25.0)


def test_fx_staler_than_fourteen_days_withholds_eur_outputs() -> None:
    data = _data(
        currency="JPY",
        close=15_000.0,
        price_date=date(2026, 1, 16),
        fx_ticker="EURJPY=X",
        fx_date=date(2026, 1, 1),
        fx_rate=150.0,
    )
    snapshot = prepare_valuation_snapshot(data, "TEST", FXEngine(data.prices))

    assert snapshot.close_eur is None
    assert snapshot.fx_reason is not None
    assert "14 calendar days" in snapshot.fx_reason
    assert snapshot.pe.metric == 20.0
    assert snapshot.pe.source == "TTM"
    assert snapshot.pe.reason is None
    assert snapshot.fcf.metric == 0.05
    assert snapshot.fcf.source == "TTM"
    assert snapshot.fcf.reason is None
    assert snapshot.implied_eps_eur is None
    assert snapshot.implied_fcf_per_share_eur is None
    result = solve_valuation_scenario(snapshot, "pe", 25.0)
    assert result.target_price_eur is None
    assert result.reason == snapshot.fx_reason


@pytest.mark.parametrize(
    ("flag", "expected_reason"),
    [
        ("currency_mismatch", "currency mismatch"),
        ("stale_fundamentals", "stale fundamentals"),
    ],
)
def test_diagnostic_flags_precede_missing_value_fallback(
    flag: str,
    expected_reason: str,
) -> None:
    data = _data(pe=None, pe_eligible=False, pe_flags=[flag])

    snapshot = prepare_valuation_snapshot(data, "TEST", FXEngine(data.prices))

    assert snapshot.pe.reason == expected_reason
    assert snapshot.pe.metric is None


def test_ineligible_numeric_leg_withholds_display_metric() -> None:
    data = _data(pe=20.0, pe_eligible=False)

    snapshot = prepare_valuation_snapshot(data, "TEST", FXEngine(data.prices))

    assert snapshot.pe.reason == "current P/E is ineligible"
    assert snapshot.pe.metric is None
    assert snapshot.implied_eps_eur is None


@pytest.mark.parametrize(
    ("value", "dtype"),
    [(True, pl.Boolean), (float("nan"), pl.Float64), (float("inf"), pl.Float64)],
)
def test_invalid_data_lag_is_not_coerced_to_int(value: object, dtype: pl.DataType) -> None:
    data = _data()
    data.valuation_baselines = data.valuation_baselines.with_columns(
        pl.lit(value, dtype=dtype).alias("current_data_lag_days")
    )

    snapshot = prepare_valuation_snapshot(data, "TEST", FXEngine(data.prices))

    assert snapshot.pe.data_lag_days is None


def test_negative_fcf_disables_only_fcf_leg() -> None:
    data = _data(fcf=-0.02, fcf_eligible=False, fcf_flags=["non_positive_fcf_yield"])
    snapshot = prepare_valuation_snapshot(data, "TEST", FXEngine(data.prices))

    assert snapshot.implied_eps_eur == 5.0
    assert snapshot.implied_fcf_per_share_eur is None
    assert snapshot.fcf.metric is None
    assert snapshot.fcf.reason == "non-positive FCF yield"
    direct = solve_valuation_scenario(snapshot, "price_eur", 120.0)
    assert direct.target_price_eur == 120.0
    assert direct.implied_pe == pytest.approx(24.0)
    assert direct.implied_fcf_yield_pct is None
    assert solve_valuation_scenario(snapshot, "pe", 24.0).target_price_eur == 120.0
    unavailable = solve_valuation_scenario(snapshot, "fcf_yield_pct", 5.0)
    assert unavailable.target_price_eur is None
    assert unavailable.reason == "non-positive FCF yield"


def test_baseline_must_match_latest_quote_date() -> None:
    data = _data()
    data.valuation_baselines = data.valuation_baselines.with_columns(
        pl.col("price_date").dt.offset_by("-1d")
    )
    snapshot = prepare_valuation_snapshot(data, "TEST", FXEngine(data.prices))

    assert snapshot.pe.metric is None
    assert snapshot.pe.reason == "missing baseline for quote date"
    direct = solve_valuation_scenario(snapshot, "price_eur", 110.0)
    assert direct.delta_close_pct == pytest.approx(10.0)
    assert solve_valuation_scenario(snapshot, "pe", 20.0).target_price_eur is None


@pytest.mark.parametrize("value", [None, "", 0.0, -1.0, float("nan"), float("inf")])
def test_invalid_scenario_inputs_return_no_outputs(value: object) -> None:
    data = _data()
    snapshot = prepare_valuation_snapshot(data, "TEST", FXEngine(data.prices))

    result = solve_valuation_scenario(snapshot, "price_eur", value)

    assert result.target_price_eur is None
    assert result.delta_close_pct is None
    assert result.implied_pe is None
    assert result.implied_fcf_yield_pct is None
    assert result.target_price_native is None
    assert result.reason == "Enter a finite positive value."


def test_tiny_fcf_yield_input_cannot_underflow_to_zero_denominator() -> None:
    data = _data()
    snapshot = prepare_valuation_snapshot(data, "TEST", FXEngine(data.prices))

    result = solve_valuation_scenario(snapshot, "fcf_yield_pct", 5e-324)

    assert result.target_price_eur is None
    assert result.reason == "FCF yield input is too small to solve."
