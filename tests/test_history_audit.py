"""Offline regressions for 20Y history audits and fundamentals ledger writes."""

import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl
import pytest
from pydantic import ValidationError

from src.config.settings import AppSettings, Config, UniverseConfig
from src.core.domain_models import (
    FINANCIAL_REPORT_SCHEMA,
    STOCK_PRICE_SCHEMA,
    FinancialReport,
    ReportType,
)
from src.core.file_manager import ParquetStorage
from src.etl.extract import DataExtractor
from src.etl.history_audit import (
    HISTORY_AUDIT_SCHEMA,
    AuditCurrencies,
    HistoryAuditor,
    audit_price_history,
    years_before,
)
from src.etl.orchestration import ETLOrchestrator
from src.etl.pipeline import ETLPipeline
from src.main import main

AS_OF = date(2026, 12, 30)


def make_prices(
    ticker: str,
    dates: list[date],
    closes: list[float],
    *,
    currency: str = "USD",
    stock_splits: list[float] | None = None,
) -> pl.DataFrame:
    assert len(dates) == len(closes)
    splits = stock_splits or [0.0] * len(dates)
    return pl.DataFrame(
        {
            "ticker": [ticker] * len(dates),
            "date": dates,
            "currency": [currency] * len(dates),
            "open": closes,
            "high": closes,
            "low": closes,
            "close": closes,
            "adj_close": closes,
            "volume": [1000] * len(dates),
            "dividend": [0.0] * len(dates),
            "stock_splits": splits,
        },
        schema=STOCK_PRICE_SCHEMA,
    )


def weekly_prices(ticker: str, years: int, *, currency: str = "USD") -> pl.DataFrame:
    start = years_before(AS_OF, years)
    dates = pl.date_range(start, AS_OF, interval="7d", eager=True).to_list()
    if dates[-1] != AS_OF:
        dates.append(AS_OF)
    return make_prices(ticker, dates, [100.0] * len(dates), currency=currency)


def audit(prices: pl.DataFrame, ticker: str = "TEST", **currencies: Any) -> pl.DataFrame:
    return audit_price_history(
        prices,
        ticker=ticker,
        quote_currency=currencies.get("quote_currency", "USD"),
        statement_currency=currencies.get("statement_currency", "USD"),
        as_of=AS_OF,
    )


def test_twenty_year_history_is_healthy() -> None:
    result = audit(weekly_prices("TEST", 20))

    assert result.item(0, "status") == "OK"
    assert result.item(0, "findings") == ""
    assert result.item(0, "history_years") == pytest.approx(20.0, abs=0.001)


def test_first_trading_day_tolerance_avoids_false_partial_history() -> None:
    prices = weekly_prices("TEST", 20).filter(
        pl.col("date") >= years_before(AS_OF, 20) + timedelta(days=5)
    )

    result = audit(prices)

    assert result.item(0, "status") == "OK"
    assert result.item(0, "findings") == ""


@pytest.mark.parametrize(
    ("years", "finding"),
    [(5, "insufficient_history"), (15, "partial_history")],
    ids=["below-minimum", "below-target"],
)
def test_short_history_is_flagged(years: int, finding: str) -> None:
    result = audit(weekly_prices("TEST", years))

    assert result.item(0, "status") == "REVIEW"
    assert finding in result.item(0, "findings")


@pytest.mark.parametrize("closes", [[100.0, 10_000.0], [10_000.0, 100.0]])
def test_gbp_pence_scale_spikes_are_flagged(closes: list[float]) -> None:
    dates = [AS_OF - timedelta(days=1), AS_OF]
    prices = make_prices("TEST.L", dates, closes, currency="GBp")

    result = audit(
        prices,
        ticker="TEST.L",
        quote_currency="GBp",
        statement_currency="GBP",
    )

    findings = result.item(0, "findings")
    assert "gbp_100x_spike" in findings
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
        "TEST",
        [AS_OF - timedelta(days=1), AS_OF],
        closes,
        stock_splits=stock_splits,
    )

    findings = audit(prices).item(0, "findings")

    assert ("potential_unadjusted_split" in findings) is expected


def test_fx_and_multiyear_price_gaps_are_distinguished() -> None:
    fx_prices = make_prices(
        "EURUSD=X",
        [AS_OF - timedelta(days=10), AS_OF - timedelta(days=1)],
        [1.1, 1.1],
    )
    stock_prices = make_prices(
        "TEST",
        [date(2006, 1, 1), date(2020, 1, 1), AS_OF],
        [100.0, 100.0, 100.0],
    )

    fx_findings = audit(fx_prices, ticker="EURUSD=X").item(0, "findings")
    stock_findings = audit(stock_prices).item(0, "findings")

    assert "fx_gap" in fx_findings
    assert "price_gap" not in fx_findings
    assert "price_gap" in stock_findings


def test_currency_mismatch_and_stale_history_are_flagged() -> None:
    prices = make_prices(
        "TEST",
        [AS_OF - timedelta(days=30), AS_OF - timedelta(days=29)],
        [100.0, 100.0],
    )

    findings = audit(prices, statement_currency="EUR").item(0, "findings")

    assert "currency_mismatch: quote USD vs statement EUR" in findings
    assert "stale_history" in findings


def test_empty_audits_preserve_the_result_schema() -> None:
    empty_prices = pl.DataFrame(schema=STOCK_PRICE_SCHEMA)

    result = audit(empty_prices)
    no_tickers = HistoryAuditor().audit([])

    assert result.schema == HISTORY_AUDIT_SCHEMA
    assert "no_price_history" in result.item(0, "findings")
    assert no_tickers.schema == HISTORY_AUDIT_SCHEMA
    assert no_tickers.is_empty()


def test_provider_currency_payload_is_validated() -> None:
    currencies = AuditCurrencies.model_validate({"currency": "GBp", "financialCurrency": "GBP"})

    assert currencies.quote_currency == "GBp"
    assert currencies.statement_currency == "GBP"
    with pytest.raises(ValidationError):
        AuditCurrencies.model_validate({"currency": 123})


class SyntheticPriceExtractor(DataExtractor):
    def __init__(self, raw_prices: pd.DataFrame) -> None:
        self.raw_prices = raw_prices
        self.start_dates: list[date] = []

    def get_full_ticker_info(self, ticker: str) -> dict[str, str]:
        return {"currency": "USD", "financialCurrency": "USD"}

    def get_prices(self, ticker: str, start_date: date) -> pd.DataFrame:
        self.start_dates.append(start_date)
        return self.raw_prices


def raw_prices(ticker: str, dates: list[date]) -> pd.DataFrame:
    columns = [
        "Open",
        "High",
        "Low",
        "Close",
        "Adj Close",
        "Volume",
        "Dividends",
        "Stock Splits",
    ]
    return pd.DataFrame(
        [[100.0, 100.0, 100.0, 100.0, 100.0, 1000, 0.0, 0.0] for _ in dates],
        index=pd.DatetimeIndex(dates, name="Date"),
        columns=pd.MultiIndex.from_product([columns, [ticker]]),
    )


def test_auditor_fetches_twenty_years_without_writing() -> None:
    dates = [AS_OF - timedelta(days=1), AS_OF]
    extractor = SyntheticPriceExtractor(raw_prices("TEST", dates))

    result = HistoryAuditor(extractor).audit(["TEST"], as_of=AS_OF)

    assert extractor.start_dates == [years_before(AS_OF, 20)]
    assert result.get_column("ticker").to_list() == ["TEST"]
    assert result.item(0, "rows") == 2


class SyntheticFundamentalsExtractor(DataExtractor):
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.info_requests: list[str] = []

    def get_full_ticker_info(self, ticker: str) -> dict[str, str]:
        self.info_requests.append(ticker)
        return {"currency": "USD", "financialCurrency": "USD"}

    def get_financials(
        self,
        ticker: str,
        report_type: ReportType = ReportType.ANNUAL,
    ) -> pd.DataFrame:
        if self.fail:
            raise ValueError("Synthetic provider failure")
        report_date = (
            pd.Timestamp("2025-12-31")
            if report_type == ReportType.ANNUAL
            else pd.Timestamp("2025-09-30")
        )
        return pd.DataFrame({report_date: {"Total Revenue": 100.0, "Net Income": 10.0}})


def metadata() -> pl.DataFrame:
    return pl.DataFrame({"ticker": ["TEST"], "currency": ["USD"]})


def seed_fundamentals(storage: ParquetStorage) -> None:
    for report_type in ReportType:
        old_date = date(2024, 12, 31) if report_type == ReportType.ANNUAL else date(2024, 9, 30)
        overlapping_date = (
            date(2025, 12, 31) if report_type == ReportType.ANNUAL else date(2025, 9, 30)
        )
        reports = [
            FinancialReport(
                ticker="TEST",
                report_date=report_date,
                period_type=report_type,
                currency="USD",
                revenue=revenue,
            )
            for report_date, revenue in [(old_date, 50.0), (overlapping_date, 999.0)]
        ]
        frame = pl.DataFrame(
            [report.model_dump() for report in reports],
            schema=FINANCIAL_REPORT_SCHEMA,
        )
        storage.atomic_write(frame, f"{report_type.value}/fundamentals_TEST")


def test_fundamentals_upsert_preserves_periods_and_reset_replaces_atomically(
    tmp_path: Path,
) -> None:
    storage = ParquetStorage(tmp_path, subdirectories=["annual", "quarterly"])
    seed_fundamentals(storage)
    pipeline = ETLPipeline(storage, SyntheticFundamentalsExtractor())

    pipeline.run_fundamental_update(["TEST"], metadata())

    for report_type in ReportType:
        filename = f"{report_type.value}/fundamentals_TEST"
        upserted = storage.read(filename).sort("report_date")
        assert upserted.height == 2
        assert upserted.get_column("revenue").to_list() == [50.0, 100.0]

    pipeline.run_fundamental_update(["TEST"], metadata(), reset_tickers={"TEST"})

    for report_type in ReportType:
        reset = storage.read(f"{report_type.value}/fundamentals_TEST")
        assert reset.height == 1
        assert reset.item(0, "revenue") == 100.0


def test_failed_reset_leaves_existing_fundamentals_untouched(tmp_path: Path) -> None:
    storage = ParquetStorage(tmp_path, subdirectories=["annual", "quarterly"])
    seed_fundamentals(storage)
    before = storage.read("annual/fundamentals_TEST")
    pipeline = ETLPipeline(storage, SyntheticFundamentalsExtractor(fail=True))

    pipeline.run_fundamental_update(["TEST"], metadata(), reset_tickers={"TEST"})

    assert storage.read("annual/fundamentals_TEST").equals(before)


def test_invalid_reset_scope_fails_before_provider_access(tmp_path: Path) -> None:
    config = Config(
        universe=UniverseConfig(stocks=["TEST"], price_only=[]),
        settings=AppSettings(base_dir=tmp_path),
    )
    extractor = SyntheticFundamentalsExtractor()
    orchestrator = ETLOrchestrator(config, extractor=extractor)

    with pytest.raises(ValueError, match="outside the selected fundamentals scope"):
        orchestrator.run_cli(full=True, fundamentals_only=True, reset_tickers={"OTHER"})

    assert extractor.info_requests == []


def test_cli_accepts_repeated_reset_ticker_flags(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = Config(
        universe=UniverseConfig(stocks=["TEST"], price_only=[]),
        settings=AppSettings(base_dir=tmp_path),
    )
    captured: dict[str, Any] = {}

    class OrchestratorRecorder:
        def __init__(self, received_config: Config) -> None:
            assert received_config == config

        def run_cli(
            self,
            *,
            full: bool = False,
            fundamentals_only: bool = False,
            reset_tickers: set[str] | None = None,
        ) -> None:
            captured.update(
                full=full,
                fundamentals_only=fundamentals_only,
                reset_tickers=reset_tickers,
            )

    monkeypatch.setattr("src.main.load_config", lambda: config)
    monkeypatch.setattr("src.main.ETLOrchestrator", OrchestratorRecorder)
    monkeypatch.setattr(
        sys,
        "argv",
        ["qc", "fundamentals", "--reset-ticker", "TEST", "--reset-ticker", "OTHER"],
    )

    main()

    assert captured == {
        "full": False,
        "fundamentals_only": True,
        "reset_tickers": {"TEST", "OTHER"},
    }


def test_audit_cli_accepts_explicit_benchmark_tickers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = Config(
        universe=UniverseConfig(stocks=["TEST"], price_only=[]),
        settings=AppSettings(base_dir=tmp_path),
    )
    captured: list[str] = []

    class AuditorRecorder:
        def audit(self, tickers: list[str]) -> pl.DataFrame:
            captured.extend(tickers)
            return pl.DataFrame(schema=HISTORY_AUDIT_SCHEMA)

    monkeypatch.setattr("src.main.load_config", lambda: config)
    monkeypatch.setattr("src.main.HistoryAuditor", AuditorRecorder)
    monkeypatch.setattr(
        sys,
        "argv",
        ["qc", "audit-history", "--tickers", "MTD", "ROG.SW"],
    )

    main()

    assert captured == ["MTD", "ROG.SW"]
