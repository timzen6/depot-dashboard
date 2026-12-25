"""Focused regressions for Startpage price and display-data preparation.

These tests preserve configured rows while requiring finite positive EUR prices and
explicit diagnostics. `prepare_startpage_watchlist` is the main entry point; the shared
AppHarness supplies realistic backward-as-of FX rates without provider I/O.
"""

from contextlib import nullcontext
from datetime import date
from typing import Any

import polars as pl
import pytest

from src.analysis.fx import FXEngine
from src.analysis.valuation_baseline import empty_baseline
from src.app.logic.data_loader import DashboardData
from src.app.logic.startpage import (
    StartpageWatchlistData,
    prepare_recent_reports,
    prepare_startpage_watchlist,
)
from src.app.views import startpage as startpage_view
from tests.conftest import AppHarness


def _dashboard_for_prices(prices: pl.DataFrame, tickers: list[str]) -> DashboardData:
    metadata = pl.DataFrame(
        {
            "ticker": tickers,
            "display_name": [None] * len(tickers),
            "short_name": tickers,
            "name": tickers,
            "country": ["United States"] * len(tickers),
            "sector": ["Technology"] * len(tickers),
            "asset_type": ["stock"] * len(tickers),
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


def test_calm_watchlist_transmits_seven_columns_and_colors_only_extremes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tickers = ["GOOD", "FAIR", "ELEVATED", "OUTSIDE", "NEUTRAL"]
    table = pl.DataFrame(
        {
            "ticker": tickers,
            "name": tickers,
            "sector": ["Technology"] * 5,
            "country": ["United States"] * 5,
            "asset_type": ["stock"] * 5,
            "price_eur": [100.0] * 5,
            "price_diagnostic": [None] * 5,
            "pe_ratio": [10.0, 20.0, 30.0, 40.0, 50.0],
            "pe_status": ["good", "fair", "elevated", "outside", "neutral"],
            "fcf_yield": [5.0] * 5,
            "fcf_status": ["neutral"] * 5,
            "pe_has_warnings": [False] * 5,
            "fcf_has_warnings": [False] * 5,
        }
    )
    watchlist = StartpageWatchlistData(table, pl.DataFrame(), pl.DataFrame())
    rendered: list[tuple[Any, dict[str, Any]]] = []

    def capture_dataframe(frame: Any, *args: Any, **kwargs: Any) -> None:
        rendered.append((frame, kwargs))

    monkeypatch.setattr(startpage_view.st, "dataframe", capture_dataframe)
    monkeypatch.setattr(startpage_view.st, "session_state", {})
    monkeypatch.setattr(startpage_view.st, "caption", lambda *args, **kwargs: None)

    startpage_view.render_stocks_to_watch_table.__wrapped__(watchlist)

    styler, kwargs = rendered[0]
    expected_columns = [
        "ticker_emoji",
        "name",
        "info",
        "price_eur",
        "pe_ratio",
        "fcf_yield",
        "details",
    ]
    assert styler.data.columns.tolist() == expected_columns
    assert list(kwargs["column_order"]) == expected_columns
    assert styler.to_html().count("background-color") == 2


def test_elevated_detail_status_preserves_fair_implied_eur_price(
    app_harness: AppHarness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data = app_harness.data
    schema = data.valuation_baselines.schema
    rows = data.valuation_baselines.to_dicts()
    pe = next(row for row in rows if row["metric"] == "pe_ratio")
    pe.update({"current_value": 22.0, "status": "elevated"})
    data.valuation_baselines = pl.DataFrame(rows, schema=schema)
    watchlist = prepare_startpage_watchlist(data, FXEngine(data.prices), ["TEST"])
    rendered: list[tuple[Any, dict[str, Any]]] = []

    def capture_dataframe(frame: Any, *args: Any, **kwargs: Any) -> None:
        rendered.append((frame, kwargs))

    monkeypatch.setattr(startpage_view.st, "dataframe", capture_dataframe)
    monkeypatch.setattr(
        startpage_view.st,
        "session_state",
        {"startpage_watchlist": {"selection": {"rows": [0], "columns": [], "cells": []}}},
    )
    monkeypatch.setattr(startpage_view.st, "container", lambda *args, **kwargs: nullcontext())
    monkeypatch.setattr(
        startpage_view.st, "columns", lambda *args, **kwargs: [nullcontext(), nullcontext()]
    )
    monkeypatch.setattr(startpage_view.st, "tabs", lambda labels: [nullcontext() for _ in labels])
    monkeypatch.setattr(startpage_view.st, "markdown", lambda *args, **kwargs: None)
    monkeypatch.setattr(startpage_view.st, "subheader", lambda *args, **kwargs: None)

    startpage_view.render_stocks_to_watch_table.__wrapped__(watchlist)

    summaries = [
        frame
        for frame, _ in rendered
        if isinstance(frame, pl.DataFrame) and set(frame.columns) == {"Field", "Value", "EUR price"}
    ]
    assert len(summaries) == 2
    pe_summary = summaries[0].to_pandas().set_index("Field")
    fair_price = watchlist.table["pe_fair_price_eur"].item()
    assert watchlist.table["pe_status"].item() == "elevated"
    assert pe_summary.loc["Status", "Value"] == "elevated"
    assert pe_summary.loc["Fair", "EUR price"] == f"€{fair_price:.2f}"


def test_watchlist_projection_preserves_details_outside_compact_view(
    app_harness: AppHarness,
) -> None:
    result = prepare_startpage_watchlist(
        app_harness.data,
        FXEngine(app_harness.data.prices),
        ["Z_NEGATIVE", "MISSING", "TEST"],
    )

    rows = result.table.to_dicts()
    assert [row["ticker"] for row in rows] == ["Z_NEGATIVE", "MISSING", "TEST"]
    unsupported = rows[0]
    assert unsupported["price_eur"] is None
    assert "unsupported currency AUD" in unsupported["price_diagnostic"]
    assert unsupported["pe_status"] == "neutral"
    assert unsupported["fcf_status"] == "neutral"
    assert "missing valuation baseline" in unsupported["pe_diagnostics"]

    missing = rows[1]
    assert missing["price_eur"] is None
    assert missing["price_diagnostic"] == "missing price data"
    assert missing["pe_status"] == "neutral"
    assert missing["fcf_status"] == "neutral"

    test = rows[2]
    assert test["price_diagnostic"] is None
    assert test["pe_ratio"] == 24.0
    assert test["pe_good"] == 19.0
    assert test["pe_fair"] == 20.0
    assert test["pe_anchor_source"] == "model"
    assert test["pe_status"] == "outside"
    assert test["pe_diagnostics"] == "—"
    assert test["fcf_yield"] == 5.0
    assert test["fcf_good"] == 4.5
    assert test["fcf_fair"] == 4.0
    assert test["fcf_anchor_source"] == "model"
    assert test["fcf_status"] == "good"
    assert test["fcf_diagnostics"] == "—"
    assert test["price_eur"] == pytest.approx(118.76)
    assert test["pe_good_price_eur"] == pytest.approx(118.76 * 19 / 24)
    assert test["pe_fair_price_eur"] == pytest.approx(118.76 * 20 / 24)
    assert test["fcf_good_price_eur"] == pytest.approx(118.76 * 0.05 / 0.045)
    assert test["fcf_fair_price_eur"] == pytest.approx(118.76 * 0.05 / 0.04)
    assert unsupported["pe_good_price_eur"] is None
    assert unsupported["fcf_good_price_eur"] is None
    assert missing["pe_fair_price_eur"] is None
    assert missing["fcf_fair_price_eur"] is None


def test_recent_reports_are_compact_bounded_and_use_clean_names() -> None:
    tickers = ["BNR.DE", "TEST", "OVERDUE", "FUTURE"]
    data = DashboardData(
        prices=pl.DataFrame(),
        metadata=pl.DataFrame(
            {
                "ticker": tickers,
                "display_name": [None] * len(tickers),
                "short_name": [
                    "Brenntag SE                   N",
                    "Test Corp",
                    "Overdue Corp",
                    "Future Corp",
                ],
                "name": tickers,
            }
        ),
        fundamentals=pl.DataFrame(
            {
                "ticker": tickers,
                "date": [
                    date(2025, 12, 31),
                    date(2026, 12, 15),
                    date(2024, 12, 31),
                    date(2027, 1, 15),
                ],
                "period_type": ["annual"] * len(tickers),
            }
        ),
        valuation_baselines=empty_baseline(),
    )

    result = prepare_recent_reports(data, tickers, today=date(2026, 12, 23))

    assert result.upcoming.to_dicts() == [
        {"name": "Brenntag SE", "est_next_annual_earning": date(2026, 12, 31)}
    ]
    assert result.recent.to_dicts() == [
        {"name": "Test Corp", "last_annual_earning": date(2026, 12, 15)}
    ]


def test_recent_reports_handle_configured_tickers_without_annual_files() -> None:
    data = _dashboard_for_prices(pl.DataFrame(), ["TEST"])

    result = prepare_recent_reports(data, ["TEST"], today=date(2026, 12, 23))

    assert result.upcoming.is_empty()
    assert result.recent.is_empty()
