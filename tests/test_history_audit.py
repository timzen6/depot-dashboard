"""Offline regressions for history audits and fundamentals ledger writes."""

from datetime import date, timedelta
from pathlib import Path
from unittest.mock import Mock

import pandas as pd
import polars as pl
import pytest

from src.core.domain_models import FINANCIAL_REPORT_SCHEMA, STOCK_PRICE_SCHEMA, ReportType
from src.core.file_manager import ParquetStorage
from src.etl.extract import DataExtractor
from src.etl.history_audit import (
    HISTORY_AUDIT_SCHEMA,
    audit_history,
    audit_price_history,
    normalize_currency,
    years_before,
)
from src.etl.pipeline import ETLPipeline

AS_OF = date(2026, 12, 30)
METADATA = pl.DataFrame({"ticker": ["TEST"], "currency": ["USD"]})


def make_prices(
    ticker: str,
    dates: list[date],
    closes: list[float],
    *,
    currency: str = "USD",
    stock_splits: list[float] | None = None,
) -> pl.DataFrame:
    assert len(dates) == len(closes)
    return pl.DataFrame(
        {
            "ticker": ticker,
            "date": dates,
            "currency": currency,
            "open": closes,
            "high": closes,
            "low": closes,
            "close": closes,
            "adj_close": closes,
            "volume": 1000,
            "dividend": 0.0,
            "stock_splits": stock_splits or [0.0] * len(dates),
        },
        schema=STOCK_PRICE_SCHEMA,
    )


def weekly_prices(ticker: str, years: int) -> pl.DataFrame:
    dates = pl.date_range(years_before(AS_OF, years), AS_OF, interval="7d", eager=True).to_list()
    if dates[-1] != AS_OF:
        dates.append(AS_OF)
    return make_prices(ticker, dates, [100.0] * len(dates))


def audit(prices: pl.DataFrame, ticker: str = "TEST", **currencies: str | None) -> pl.DataFrame:
    return audit_price_history(
        prices,
        ticker=ticker,
        quote_currency=currencies.get("quote_currency", "USD"),
        statement_currency=currencies.get("statement_currency", "USD"),
        as_of=AS_OF,
    )


@pytest.mark.parametrize("days_late", [0, 5], ids=["exact-start", "trading-day-tolerance"])
def test_twenty_year_history_is_healthy(days_late: int) -> None:
    start = years_before(AS_OF, 20) + timedelta(days=days_late)
    result = audit(weekly_prices("TEST", 20).filter(pl.col("date") >= start))

    assert result.select("status", "findings").row(0) == ("OK", "")
    assert result.item(0, "history_years") == pytest.approx(20.0, abs=0.02)


@pytest.mark.parametrize(
    ("years", "finding"), [(5, "insufficient_history"), (15, "partial_history")]
)
def test_short_history_is_flagged(years: int, finding: str) -> None:
    result = audit(weekly_prices("TEST", years))

    assert result.item(0, "status") == "REVIEW"
    assert finding in result.item(0, "findings")


@pytest.mark.parametrize(
    ("ticker", "currency", "closes", "expected"),
    [
        ("TEST.L", "GBp", [100.0, 10_000.0], True),
        ("TEST.L", "GBP", [10_000.0, 100.0], True),
        ("TEST.L", "USD", [100.0, 10_000.0], True),
        ("TEST", "GBP", [100.0, 10_000.0], True),
        ("TEST", "USD", [100.0, 10_000.0], False),
    ],
)
def test_gbp_scale_spikes_cover_currency_and_listing(
    ticker: str, currency: str, closes: list[float], expected: bool
) -> None:
    dates = [AS_OF - timedelta(days=1), AS_OF]
    statement_currency = "GBP" if currency in {"GBp", "GBP"} else "USD"
    findings = audit(
        make_prices(ticker, dates, closes, currency=currency),
        ticker=ticker,
        quote_currency=currency,
        statement_currency=statement_currency,
    ).item(0, "findings")

    assert ("gbp_100x_spike" in findings) is expected
    assert "currency_mismatch" not in findings


@pytest.mark.parametrize(
    ("closes", "stock_splits", "expected"),
    [
        ([100.0, 50.0], [0.0, 0.0], True),
        ([100.0, 50.0], [0.0, 2.0], True),
        ([100.0, 100.0], [0.0, 2.0], False),
    ],
    ids=["missing-action", "inconsistent-action", "adjusted"],
)
def test_split_cliffs_require_an_unadjusted_price_jump(
    closes: list[float], stock_splits: list[float], expected: bool
) -> None:
    prices = make_prices(
        "TEST", [AS_OF - timedelta(days=1), AS_OF], closes, stock_splits=stock_splits
    )

    findings = audit(prices).item(0, "findings")

    assert ("potential_unadjusted_split" in findings) is expected


@pytest.mark.parametrize(
    ("ticker", "gap_days", "code", "expected"),
    [
        ("TEST", 21, "price_gap", False),
        ("TEST", 22, "price_gap", True),
        ("TEST", 60, "price_gap", True),
        ("EURUSD=X", 7, "fx_gap", False),
        ("EURUSD=X", 8, "fx_gap", True),
    ],
)
def test_gap_thresholds(ticker: str, gap_days: int, code: str, expected: bool) -> None:
    prices = make_prices(ticker, [AS_OF - timedelta(days=gap_days), AS_OF], [100.0, 100.0])

    findings = audit(prices, ticker=ticker).item(0, "findings")

    assert (code in findings) is expected


@pytest.mark.parametrize(
    ("quote", "statement", "last_date", "expected"),
    [
        ("USD", "EUR", AS_OF - timedelta(days=29), "currency_mismatch"),
        ("USD", "USD", AS_OF - timedelta(days=29), "stale_history"),
        (None, "USD", AS_OF, "quote_currency_missing"),
        ("USD", None, AS_OF, "statement_currency_missing"),
        ("USD", "USD", AS_OF + timedelta(days=1), "future_price_date"),
    ],
)
def test_currency_and_date_findings(
    quote: str | None, statement: str | None, last_date: date, expected: str
) -> None:
    prices = make_prices("TEST", [last_date - timedelta(days=1), last_date], [100.0, 100.0])

    findings = audit(prices, quote_currency=quote, statement_currency=statement).item(0, "findings")

    assert expected in findings


def test_empty_audits_preserve_the_result_schema() -> None:
    result = audit(pl.DataFrame(schema=STOCK_PRICE_SCHEMA))
    no_tickers = audit_history([], extractor=Mock(spec=DataExtractor))

    assert result.schema == no_tickers.schema == HISTORY_AUDIT_SCHEMA
    assert "no_price_history" in result.item(0, "findings")
    assert no_tickers.is_empty()


def test_invalid_currency_label_is_rejected() -> None:
    with pytest.raises(ValueError, match="Currency labels must be strings"):
        normalize_currency(123)


@pytest.mark.parametrize(
    ("value", "expected"),
    [("GBp", "GBp"), (" gbp ", "GBP"), ("usd", "USD"), (None, None), ("", None)],
)
def test_currency_normalization(value: object, expected: str | None) -> None:
    assert normalize_currency(value) == expected


def fundamentals_extractor(*, fail: bool = False) -> Mock:
    extractor = Mock(spec=DataExtractor)

    def get_financials(ticker: str, report_type: ReportType) -> pd.DataFrame:
        if fail:
            raise ValueError("Synthetic provider failure")
        month, day = (12, 31) if report_type == ReportType.ANNUAL else (9, 30)
        report_date = pd.Timestamp(2025, month, day)
        return pd.DataFrame({report_date: {"Total Revenue": 100.0, "Net Income": 10.0}})

    extractor.get_financials.side_effect = get_financials
    return extractor


def seed_fundamentals(storage: ParquetStorage) -> None:
    periods = [
        (ReportType.ANNUAL, date(2024, 12, 31), date(2025, 12, 31)),
        (ReportType.QUARTERLY, date(2024, 9, 30), date(2025, 9, 30)),
    ]
    for report_type, old_date, overlapping_date in periods:
        base = {"ticker": "TEST", "period_type": report_type.value, "currency": "USD"}
        reports = [
            {**base, "report_date": report_date, "revenue": revenue}
            for report_date, revenue in [(old_date, 50.0), (overlapping_date, 999.0)]
        ]
        storage.atomic_write(
            pl.DataFrame(reports, schema=FINANCIAL_REPORT_SCHEMA),
            f"{report_type.value}/fundamentals_TEST",
        )


def test_fundamentals_upsert_preserves_periods_and_reset_replaces_atomically(
    tmp_path: Path,
) -> None:
    storage = ParquetStorage(tmp_path, subdirectories=["annual", "quarterly"])
    seed_fundamentals(storage)
    pipeline = ETLPipeline(storage, fundamentals_extractor())

    pipeline.run_fundamental_update(["TEST"], METADATA)

    for report_type in ReportType:
        upserted = storage.read(f"{report_type.value}/fundamentals_TEST").sort("report_date")
        assert upserted.get_column("revenue").to_list() == [50.0, 100.0]

    pipeline.run_fundamental_update(["TEST"], METADATA, reset_tickers={"TEST"})

    for report_type in ReportType:
        reset = storage.read(f"{report_type.value}/fundamentals_TEST")
        assert reset.get_column("revenue").to_list() == [100.0]


def test_failed_reset_leaves_existing_fundamentals_untouched(tmp_path: Path) -> None:
    storage = ParquetStorage(tmp_path, subdirectories=["annual", "quarterly"])
    seed_fundamentals(storage)
    before = storage.read("annual/fundamentals_TEST")
    pipeline = ETLPipeline(storage, fundamentals_extractor(fail=True))

    pipeline.run_fundamental_update(["TEST"], METADATA, reset_tickers={"TEST"})

    assert storage.read("annual/fundamentals_TEST").equals(before)
