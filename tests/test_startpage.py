"""Focused regressions for Startpage price and display-data preparation.

These tests preserve configured rows while requiring finite positive EUR prices and
explicit diagnostics. `prepare_startpage_watchlist` is the main entry point; the shared
AppHarness supplies realistic backward-as-of FX rates without provider I/O.
"""

from datetime import date

import polars as pl
import pytest

from src.analysis.fx import FXEngine
from src.analysis.valuation_baseline import empty_baseline
from src.app.logic.data_loader import DashboardData
from src.app.logic.startpage import prepare_startpage_watchlist
from tests.conftest import AppHarness


def _dashboard_for_prices(prices: pl.DataFrame, tickers: list[str]) -> DashboardData:
    metadata = pl.DataFrame(
        {
            "ticker": tickers,
            "display_name": [None] * len(tickers),
            "short_name": tickers,
            "name": tickers,
        }
    )
    return DashboardData(
        prices=prices,
        fundamentals=pl.DataFrame(),
        metadata=metadata,
        valuation_baselines=empty_baseline(),
    )


@pytest.mark.parametrize(
    ("ticker", "close", "currency", "expected_reason"),
    [
        ("NULL", None, "EUR", "missing close price"),
        ("NAN", float("nan"), "USD", "invalid close price"),
        ("ZERO", 0.0, "EUR", "invalid close price"),
        ("NEGATIVE", -1.0, "USD", "invalid close price"),
        ("INFINITE", float("inf"), "EUR", "invalid close price"),
    ],
)
def test_invalid_latest_close_is_null_with_a_diagnostic(
    app_harness: AppHarness,
    ticker: str,
    close: float | None,
    currency: str,
    expected_reason: str,
) -> None:
    prices = pl.DataFrame(
        {
            "ticker": [ticker],
            "date": [date(2026, 12, 31)],
            "close": [close],
            "currency": [currency],
        }
    )
    data = _dashboard_for_prices(prices, [ticker])

    result = prepare_startpage_watchlist(
        data,
        FXEngine(app_harness.data.prices),
        [ticker],
    )

    row = result.table.row(0, named=True)
    assert row["ticker"] == ticker
    assert row["price_eur"] is None
    assert expected_reason in row["price_diagnostic"]


@pytest.mark.parametrize(("currency", "expected"), [("EUR", 100.0), ("USD", 80.0)])
def test_valid_latest_close_keeps_strict_eur_value(
    app_harness: AppHarness,
    currency: str,
    expected: float,
) -> None:
    prices = pl.DataFrame(
        {
            "ticker": ["VALID"],
            "date": [date(2026, 12, 31)],
            "close": [100.0],
            "currency": [currency],
        }
    )
    data = _dashboard_for_prices(prices, ["VALID"])

    result = prepare_startpage_watchlist(
        data,
        FXEngine(app_harness.data.prices),
        ["VALID"],
    )

    row = result.table.row(0, named=True)
    assert row["price_eur"] == pytest.approx(expected)
    assert row["price_diagnostic"] is None


def test_nonfinite_converted_close_is_null_with_a_diagnostic() -> None:
    day = date(2026, 12, 31)
    prices = pl.DataFrame(
        {
            "ticker": ["HUGE", "EURUSD=X"],
            "date": [day, day],
            "close": [1e308, 1e-308],
            "currency": ["USD", "USD"],
        }
    )
    data = _dashboard_for_prices(prices, ["HUGE"])

    result = prepare_startpage_watchlist(data, FXEngine(prices), ["HUGE"])

    row = result.table.row(0, named=True)
    assert row["price_eur"] is None
    assert "invalid EUR close after conversion" in row["price_diagnostic"]
