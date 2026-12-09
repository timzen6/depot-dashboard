"""Tests for PortfolioEngine group resolution and the Transaction.group schema field.

Covers the bug from docs/development/group-fix.md (issue #86): custom groups were
lost for tickers that enter a transactional portfolio only via `transactions:`.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date

import polars as pl
import pytest
from loguru import logger
from pydantic import ValidationError

from src.analysis.portfolio import PortfolioEngine
from src.config.models import Portfolio, PortfoliosConfig, PortfolioType, Position
from src.core.domain_models import Transaction, TransactionType

PRICE_SCHEMA = {
    "date": pl.Date,
    "ticker": pl.Utf8,
    "close": pl.Float64,
    "close_EUR": pl.Float64,
    "currency": pl.Utf8,
    "dividend": pl.Float64,
    "stock_splits": pl.Float64,
}

DAYS = ["2025-01-02", "2025-01-03", "2025-06-03", "2025-06-04", "2026-03-02", "2026-03-03"]


def _prices(tickers: list[str], days: list[str] = DAYS, close: float = 100.0) -> pl.DataFrame:
    rows = [
        {
            "date": date.fromisoformat(d),
            "ticker": t,
            "close": close,
            "close_EUR": close,
            "currency": "EUR",
            "dividend": 0.0,
            "stock_splits": None,
        }
        for d in days
        for t in tickers
    ]
    return pl.DataFrame(rows, schema=PRICE_SCHEMA)


def _tx(
    ticker: str,
    tx_type: TransactionType,
    shares: float,
    day: str,
    group: str | None = None,
) -> Transaction:
    return Transaction(
        date=date.fromisoformat(day), ticker=ticker, type=tx_type, shares=shares, group=group
    )


def _transactional(positions: list[Position], transactions: list[Transaction]) -> Portfolio:
    return Portfolio(
        name="p",
        type=PortfolioType.TRANSACTIONAL,
        start_date="2025-01-01",
        positions=positions,
        transactions=transactions,
    )


@contextmanager
def _captured_logs(level: str = "WARNING") -> Iterator[list[str]]:
    messages: list[str] = []
    sink_id = logger.add(
        lambda m: messages.append(m.record["message"]), level=level, format="{message}"
    )
    try:
        yield messages
    finally:
        logger.remove(sink_id)


def _history(portfolio: Portfolio, tickers: list[str]) -> pl.DataFrame:
    return PortfolioEngine().calculate_portfolio_history(portfolio, _prices(tickers))


def _groups_of(history: pl.DataFrame, ticker: str) -> set[str]:
    return set(history.filter(pl.col("ticker") == ticker)["group"].unique().to_list())


def test_transaction_group_appears_for_transaction_only_ticker() -> None:
    p = _transactional(
        positions=[Position(ticker="MSFT", shares=5.0, group="Tech")],
        transactions=[_tx("MC.PA", TransactionType.BUY, 5.0, "2025-06-03", group="Luxury")],
    )
    history = _history(p, ["MSFT", "MC.PA"])
    assert _groups_of(history, "MC.PA") == {"Luxury"}
    assert _groups_of(history, "MSFT") == {"Tech"}


def test_position_group_wins_over_transaction_group() -> None:
    p = _transactional(
        positions=[Position(ticker="V", shares=4.0, group="Finance")],
        transactions=[_tx("V", TransactionType.BUY, 2.0, "2025-06-03", group="Core")],
    )
    with _captured_logs() as messages:
        history = _history(p, ["V"])
    assert _groups_of(history, "V") == {"Finance"}
    assert any("conflicting" in m and "'V'" in m for m in messages)


def test_conflicting_transaction_groups_first_wins_with_warning() -> None:
    p = _transactional(
        positions=[],
        transactions=[
            _tx("V", TransactionType.BUY, 4.0, "2025-01-03", group="Finance"),
            _tx("V", TransactionType.BUY, 10.0, "2026-03-02", group="Core"),
        ],
    )
    with _captured_logs() as messages:
        history = _history(p, ["V"])
    assert _groups_of(history, "V") == {"Finance"}
    assert any("conflicting" in m and "Core" in m for m in messages)


def test_ungrouped_transactional_ticker_warns_and_shows_na() -> None:
    p = _transactional(
        positions=[],
        transactions=[_tx("XYZ", TransactionType.BUY, 1.0, "2025-06-03")],
    )
    with _captured_logs() as messages:
        history = _history(p, ["XYZ"])
    assert _groups_of(history, "XYZ") == {"N/A"}
    assert any("XYZ" in m and "N/A" in m for m in messages)


def test_group_only_position_sets_group_but_emits_no_event() -> None:
    # shares=None position in a transactional portfolio: pure group assignment
    p = _transactional(
        positions=[Position(ticker="MC.PA", group="Luxury")],
        transactions=[_tx("MSFT", TransactionType.BUY, 5.0, "2025-06-03", group="Tech")],
    )
    engine = PortfolioEngine()
    prices = _prices(["MSFT", "MC.PA"])
    events, _ = engine._transaction_events(p, prices)
    assert {e["ticker"] for e in events} == {"MSFT"}
    assert engine.get_open_tickers(p, prices) == ["MSFT"]
    # the group-only position still feeds the ticker->group map ...
    assert engine._ticker_group_map(p)["MC.PA"] == "Luxury"
    # ... but the ticker gets no history rows (no shares were ever booked)
    history = engine.calculate_portfolio_history(p, prices)
    assert "MC.PA" not in set(history["ticker"].unique().to_list())
    assert _groups_of(history, "MSFT") == {"Tech"}


def test_transaction_rejects_unknown_keys() -> None:
    with pytest.raises(ValidationError):
        Transaction(
            date=date(2025, 6, 3),
            ticker="MC.PA",
            type=TransactionType.BUY,
            shares=5.0,
            grp="Luxury",  # typo must fail loudly, not be silently dropped
        )


def test_config_keeps_group_on_transactions() -> None:
    cfg = PortfoliosConfig(
        **{
            "portfolios": {
                "qc_transact": {
                    "type": "transactional",
                    "start_date": "2025-01-01",
                    "positions": [{"ticker": "MSFT", "shares": 5.0, "group": "Tech"}],
                    "transactions": [
                        {
                            "date": "2025-12-03",
                            "type": "buy",
                            "ticker": "MC.PA",
                            "shares": 5.0,
                            "group": "Luxury",
                        }
                    ],
                }
            }
        }
    )
    assert cfg.portfolios["qc_transact"].transactions[0].group == "Luxury"


def test_position_transaction_group_conflict_warns_at_load() -> None:
    with _captured_logs() as messages:
        PortfoliosConfig(
            **{
                "portfolios": {
                    "p": {
                        "type": "transactional",
                        "start_date": "2025-01-01",
                        "positions": [{"ticker": "V", "shares": 4.0, "group": "Finance"}],
                        "transactions": [
                            {
                                "date": "2025-06-03",
                                "type": "buy",
                                "ticker": "V",
                                "shares": 2.0,
                                "group": "Core",
                            }
                        ],
                    }
                }
            }
        )
    assert any("keeping the position group" in m for m in messages)
