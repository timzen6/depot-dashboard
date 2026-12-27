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
            for day in reversed(range(210))
        ]
    )
    annual = pl.DataFrame(
        [
            {
                "ticker": ticker,
                "report_date": date(year, 12, 31),
                "period_type": "annual",
                "revenue_growth": float("inf") if year == 2024 else 0.125,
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
    assert [(row["ticker"], row["report_date"], row["revenue_growth"]) for row in rows] == [
        ("ONE", "2024-12-31", None),
        ("ONE", "2025-12-31", 0.125),
        ("TWO", "2024-12-31", None),
        ("TWO", "2025-12-31", 0.125),
    ]
    timing = context["timing"]
    one, two = [dict(zip(timing["columns"], row, strict=True)) for row in timing["data"]]
    assert (one["ticker"], two["ticker"]) == ("ONE", "TWO")
    assert one["z_score"] == two["z_score"] > 0
    assert one["close_EUR"] == 309.0 and one["close_EUR_reason"] is None
    assert two["close_EUR"] is None and "unsupported currency KRW" in two["close_EUR_reason"]


def test_universe_filters_metadata_and_preserves_watchlist_priority(tmp_path: Path) -> None:
    data = MarketDataset(
        pl.DataFrame(),
        pl.DataFrame(),
        pl.DataFrame(
            {
                "ticker": ["AAA", "BBB", "CCC"],
                "name": ["Alpha [Group]", "Beta", "Alpha Minerals"],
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
    config = tmp_path / "landing_page.yaml"
    config.write_text("watchlist_tickers: [BBB, NEW, AAA]\n", encoding="utf-8")
    core = list_watchlists(data, load_landing_page_config(config))["core"]
    assert core["ticker"].to_list() == ["BBB", "NEW", "AAA"]
    assert core["name"].to_list() == ["Beta", None, "Alpha [Group]"]
    assert not {"cost_basis", "shares", "transactions"}.intersection(core.columns)
