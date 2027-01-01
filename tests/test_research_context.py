"""Exercise category selection and the metadata-only universe with synthetic local data."""

import json
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from src.analysis.fx import FXEngine
from src.config.landing_page import load_landing_page_config
from src.research.context import build_stock_context
from src.research.dataset import MarketDataset
from src.research.universe import list_universe, list_watchlists


def test_multi_ticker_context_filters_categories_and_caps_annual_history() -> None:
    prices = pl.DataFrame(
        [
            {
                "ticker": ticker,
                "date": date(2026, 1, 1) + timedelta(days=day),
                "close": float(100 + day),
                "currency": currency,
            }
            for ticker, currency in [("ONE", "EUR"), ("TWO", "KRW"), ("OMIT", "EUR")]
            for day in reversed(range(310))
        ]
    )
    annual = pl.DataFrame(
        [
            {
                "ticker": ticker,
                "report_date": None if year == 2025 else date(year, 12, 31),
                "date": date(year, 12, 30) if year != 2025 else date(year, 12, 31),
                "period_type": "annual",
                "revenue_growth": float("inf") if year == 2024 else 0.125,
                "revenue_growth_5y_avg": None if year == 2024 else 0.075,
            }
            for ticker in ("ONE", "OMIT", "TWO")
            for year in (2025, 2023, 2024)
        ]
    )
    data = MarketDataset(prices, annual, pl.DataFrame())
    context = build_stock_context(
        data,
        FXEngine(prices),
        ["TWO", "ONE", "UNKNOWN"],
        ["fundamentals", "timing"],
        annual_years=2,
    )
    assert set(context) == {"fundamentals", "timing"}
    json.dumps(context, allow_nan=False)
    fundamentals = context["fundamentals"]
    rows = [dict(zip(fundamentals["columns"], row, strict=True)) for row in fundamentals["data"]]
    assert [
        (
            row["ticker"],
            row["report_date"],
            row["revenue_growth"],
            row["revenue_growth_5y_avg"],
        )
        for row in rows
    ] == [
        ("ONE", "2024-12-31", None, None),
        ("ONE", "2025-12-31", 0.125, 0.075),
        ("TWO", "2024-12-31", None, None),
        ("TWO", "2025-12-31", 0.125, 0.075),
    ]
    description = fundamentals["metric_descriptions"]["revenue_growth_5y_avg"]
    assert "3–5 contiguous valid positive-revenue annual changes" in description
    assert "ending at each report date" in description
    timing = context["timing"]
    one, two = [dict(zip(timing["columns"], row, strict=True)) for row in timing["data"]]
    assert (one["ticker"], two["ticker"]) == ("ONE", "TWO")
    assert one["z_score"] == two["z_score"] > 0
    assert one["dist_200_pct"] == two["dist_200_pct"] > 0
    assert one["vola_annual_pct"] == two["vola_annual_pct"] > 0
    assert one["sma200_percentile"] == two["sma200_percentile"] == 0.0
    assert one["valuation_class"] == two["valuation_class"] == "💎 Deep Pullback"
    assert one["tactical_class"] == two["tactical_class"] == "⚡ Extended"
    assert one["close_EUR"] == 409.0 and one["close_EUR_reason"] is None
    assert one["sma_200_EUR"] == 309.5
    assert one["sma_50_EUR"] == 384.5
    assert two["close_EUR"] is None and "unsupported currency KRW" in two["close_EUR_reason"]
    assert two["sma_200_EUR"] is None and two["sma_50_EUR"] is None


def test_timing_keeps_columns_when_there_are_no_dated_quotes() -> None:
    prices = pl.DataFrame(
        {"ticker": ["TEST"], "date": [None], "close": [100.0], "currency": ["EUR"]},
        schema_overrides={"date": pl.Date},
    )
    data = MarketDataset(prices, pl.DataFrame(), pl.DataFrame())
    timing = build_stock_context(data, FXEngine(prices), ["TEST"], ["timing"])["timing"]

    assert timing["data"] == []
    assert {"sma200_percentile", "valuation_class", "tactical_class"} <= set(timing["columns"])


def test_universe_filters_metadata_and_preserves_watchlist_priority(tmp_path: Path) -> None:
    data = MarketDataset(
        pl.DataFrame(),
        pl.DataFrame(),
        pl.DataFrame(
            {
                "ticker": ["AAA", "BBB", "CCC"],
                "name": ["Alpha Incorporation", "Beta", "Alpha Minerals"],
                "short_name": ["Alpha [Group]", "Beta", "Alpha Minerals"],
                "display_name": ["Portfolio Alias", None, None],
                "sector": ["Technology", "Technology", "Materials"],
                "country": ["Germany", "US", "Germany"],
                "cost_basis": [1, 2, 3],
                "shares": [2, 3, 4],
                "transactions": [[], [], []],
            }
        ),
    )
    assert list_universe(data)["ticker"].to_list() == ["AAA", "BBB", "CCC"]
    filtered = list_universe(data, sector="technology", country="GERMANY", query="[group]")
    assert filtered["ticker"].to_list() == ["AAA"]
    assert filtered["short_name"].to_list() == ["Alpha [Group]"]
    assert list_universe(data, query="Portfolio Alias").is_empty()
    config = tmp_path / "landing_page.yaml"
    config.write_text("watchlist_tickers: [BBB, NEW, AAA]\n", encoding="utf-8")
    core = list_watchlists(data, load_landing_page_config(config))["core"]
    assert core["ticker"].to_list() == ["BBB", "NEW", "AAA"]
    assert core["name"].to_list() == ["Beta", None, "Alpha Incorporation"]
    assert not {"display_name", "cost_basis", "shares", "transactions"}.intersection(core.columns)
