"""Tests for PortfolioEngine.get_open_tickers (transactional: fully sold tickers excluded)."""

from datetime import date

import polars as pl

from src.analysis.portfolio import PortfolioEngine
from src.config.models import Portfolio, PortfolioType, Position
from src.core.domain_models import Transaction, TransactionType


def _tx(ticker: str, tx_type: TransactionType, shares: float, day: str) -> Transaction:
    return Transaction(date=date.fromisoformat(day), ticker=ticker, type=tx_type, shares=shares)


def _transactional(positions: list[Position], transactions: list[Transaction]) -> Portfolio:
    return Portfolio(
        name="p",
        type=PortfolioType.TRANSACTIONAL,
        start_date="2025-01-01",
        positions=positions,
        transactions=transactions,
    )


def _splits_prices(splits: dict[str, list[tuple[str, float]]]) -> pl.DataFrame:
    """Minimal price frame with only the columns get_open_tickers needs."""
    rows = [
        {"date": date.fromisoformat(d), "ticker": ticker, "stock_splits": factor}
        for ticker, entries in splits.items()
        for d, factor in entries
    ]
    return pl.DataFrame(
        rows, schema={"date": pl.Date, "ticker": pl.Utf8, "stock_splits": pl.Float64}
    )


def test_bought_then_fully_sold_is_excluded() -> None:
    p = _transactional(
        positions=[Position(ticker="JNJ", shares=4.0), Position(ticker="MSFT", shares=5.0)],
        transactions=[_tx("JNJ", TransactionType.SELL, 4.0, "2025-12-08")],
    )
    engine = PortfolioEngine()
    assert engine.get_open_tickers(p, _splits_prices({})) == ["MSFT"]
    # historical list still contains the sold ticker (needed for ETL/valuation)
    assert set(p.tickers) == {"JNJ", "MSFT"}


def test_split_can_close_position_fully() -> None:
    """UNA.AS case: 9:8 consolidation (0.888889) on 2025-12-09.

    10 + 46 bought before the split -> 49.78 after split -> broker sells the
    0.78 fraction -> 49.0 left -> the sell of 49.0 closes the position.
    """
    p = _transactional(
        positions=[Position(ticker="UNA.AS", shares=10.0)],
        transactions=[
            _tx("UNA.AS", TransactionType.BUY, 46.0, "2025-12-08"),
            _tx("UNA.AS", TransactionType.SELL, 49.0, "2026-01-02"),
        ],
    )
    prices = _splits_prices({"UNA.AS": [("2025-12-09", 0.888889)]})
    assert PortfolioEngine().get_open_tickers(p, prices) == []


def test_partial_sell_is_kept() -> None:
    p = _transactional(
        positions=[Position(ticker="MSFT", shares=5.0)],
        transactions=[_tx("MSFT", TransactionType.SELL, 2.0, "2025-12-08")],
    )
    assert PortfolioEngine().get_open_tickers(p, _splits_prices({})) == ["MSFT"]


def test_transaction_only_buy_is_kept() -> None:
    p = _transactional(
        positions=[],
        transactions=[_tx("MC.PA", TransactionType.BUY, 5.0, "2025-12-03")],
    )
    assert PortfolioEngine().get_open_tickers(p, _splits_prices({})) == ["MC.PA"]


def test_non_transactional_returns_all_tickers() -> None:
    p = Portfolio(
        name="abs",
        type=PortfolioType.ABSOLUTE,
        positions=[Position(ticker="MSFT", shares=5.0), Position(ticker="AAPL", shares=1.0)],
    )
    assert set(PortfolioEngine().get_open_tickers(p, _splits_prices({}))) == {"AAPL", "MSFT"}
