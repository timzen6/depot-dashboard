"""Offline regressions for shared CLI and Admin ETL orchestration."""

import argparse
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from src.config.models import PortfoliosConfig
from src.config.settings import AppSettings, Config, UniverseConfig
from src.core.admin_engine import AdminEngine
from src.core.domain_models import ReportType
from src.etl.extract import DataExtractor
from src.etl.pipeline import ETLPipeline
from src.main import cmd_etl, cmd_etl_fundamentals, cmd_update_metadata

PORTFOLIO_STOCK = "PORTFOLIO"
UNIVERSE_STOCK = "UNIVERSE"
FX_TICKER = "EURUSD=X"
TREASURY_TICKER = "^TNX"
PRICE_ONLY_TICKERS = [FX_TICKER, TREASURY_TICKER]


class ProviderRecorder:
    def __init__(self) -> None:
        self.metadata: list[str] = []
        self.prices: list[tuple[str, date]] = []
        self.fundamentals: list[tuple[str, ReportType]] = []
        self.currency_requests: list[str] = []
        self.metadata_failures: set[str] = set()
        self.quote_types: dict[str, str] = {}

    def clear_requests(self) -> None:
        self.metadata.clear()
        self.prices.clear()
        self.fundamentals.clear()
        self.currency_requests.clear()


def make_config(
    tmp_path: Path,
    *,
    portfolio_tickers: list[str] | None = None,
    price_only_tickers: list[str] | None = None,
) -> Config:
    portfolios = portfolio_tickers or [PORTFOLIO_STOCK]
    price_only = PRICE_ONLY_TICKERS if price_only_tickers is None else price_only_tickers
    return Config(
        universe=UniverseConfig(stocks=[UNIVERSE_STOCK], price_only=price_only),
        settings=AppSettings(
            base_dir=tmp_path / "store", curated_dir=tmp_path / "curated" / "annual"
        ),
        portfolios=PortfoliosConfig(
            portfolios={
                "user": {
                    "type": "watchlist",
                    "positions": [{"ticker": ticker} for ticker in portfolios],
                }
            }
        ),
    )


def price_frame(ticker: str, start_date: date) -> pd.DataFrame:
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
        [[25.0, 26.0, 24.0, 25.0, 24.5, 1000, 0.0, 0.0]],
        index=pd.DatetimeIndex([pd.Timestamp(max(date(2026, 1, 2), start_date))], name="Date"),
        columns=pd.MultiIndex.from_product([columns, [ticker]]),
    )


@pytest.fixture
def provider(monkeypatch: pytest.MonkeyPatch) -> ProviderRecorder:
    recorder = ProviderRecorder()

    def get_full_ticker_info(_self: DataExtractor, ticker: str) -> dict[str, str]:
        recorder.metadata.append(ticker)
        if ticker in recorder.metadata_failures:
            raise ValueError(f"Synthetic metadata failure for {ticker}")
        quote_type = recorder.quote_types.get(
            ticker,
            {
                FX_TICKER: "CURRENCY",
                TREASURY_TICKER: "INDEX",
                "^FVX": "INDEX",
                "GC=F": "FUTURE",
                "SI=F": "FUTURE",
            }.get(ticker, "EQUITY"),
        )
        return {
            "ticker": ticker,
            "shortName": ticker,
            "quoteType": quote_type,
            "currency": "USD",
        }

    def get_full_ticker_calendar(_self: DataExtractor, ticker: str) -> dict[str, str]:
        return {"ticker": ticker}

    def get_ticker_info(_self: DataExtractor, ticker: str) -> dict[str, str]:
        recorder.currency_requests.append(ticker)
        return {"currency": "USD"}

    def get_prices(_self: DataExtractor, ticker: str, start_date: date) -> pd.DataFrame:
        recorder.prices.append((ticker, start_date))
        return price_frame(ticker, start_date)

    def get_financials(
        _self: DataExtractor,
        ticker: str,
        report_type: ReportType = ReportType.ANNUAL,
    ) -> pd.DataFrame:
        recorder.fundamentals.append((ticker, report_type))
        report_date = (
            pd.Timestamp("2025-12-31")
            if report_type == ReportType.ANNUAL
            else pd.Timestamp("2025-09-30")
        )
        return pd.DataFrame({report_date: {"Total Revenue": 100.0, "Net Income": 10.0}})

    monkeypatch.setattr(DataExtractor, "get_full_ticker_info", get_full_ticker_info)
    monkeypatch.setattr(DataExtractor, "get_full_ticker_calendar", get_full_ticker_calendar)
    monkeypatch.setattr(DataExtractor, "get_ticker_info", get_ticker_info)
    monkeypatch.setattr(DataExtractor, "get_prices", get_prices)
    monkeypatch.setattr(DataExtractor, "get_financials", get_financials)
    return recorder


def test_default_etl_bootstraps_price_only_tickers_on_a_fresh_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, provider: ProviderRecorder
) -> None:
    config = make_config(tmp_path)
    config_loads = 0

    def load_config_once() -> Config:
        nonlocal config_loads
        config_loads += 1
        return config

    monkeypatch.setattr("src.main.load_config", load_config_once)

    cmd_etl(argparse.Namespace(full=False))

    assert config_loads == 1
    expected_price_scope = [PORTFOLIO_STOCK, FX_TICKER, TREASURY_TICKER]
    assert provider.metadata == expected_price_scope
    assert [ticker for ticker, _ in provider.prices] == expected_price_scope
    assert provider.fundamentals == [
        (PORTFOLIO_STOCK, ReportType.ANNUAL),
        (PORTFOLIO_STOCK, ReportType.QUARTERLY),
    ]

    for ticker in expected_price_scope:
        prices = pl.read_parquet(config.settings.prices_dir / f"prices_{ticker}.parquet")
        assert prices.select("ticker").to_series().to_list() == [ticker]
    assert not (config.settings.prices_dir / f"prices_{UNIVERSE_STOCK}.parquet").exists()
    for report_type in ReportType:
        fundamentals_path = (
            config.settings.fundamentals_dir
            / report_type.value
            / f"fundamentals_{PORTFOLIO_STOCK}.parquet"
        )
        assert pl.read_parquet(fundamentals_path).height == 1
    for ticker in PRICE_ONLY_TICKERS:
        for report_type in ReportType:
            assert not (
                config.settings.fundamentals_dir
                / report_type.value
                / f"fundamentals_{ticker}.parquet"
            ).exists()


def fundamental_requests(*tickers: str) -> list[tuple[str, ReportType]]:
    return [(ticker, report_type) for ticker in tickers for report_type in ReportType]


def set_metadata_last_updated(config: Config, last_updated: date) -> None:
    path = config.settings.metadata_dir / "asset_metadata.parquet"
    metadata = pl.read_parquet(path)
    metadata.with_columns(pl.lit(last_updated).alias("last_updated")).write_parquet(path)


def test_full_etl_expands_scope_without_forcing_history_reload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, provider: ProviderRecorder
) -> None:
    config = make_config(tmp_path)
    monkeypatch.setattr("src.main.load_config", lambda: config)
    cmd_etl(argparse.Namespace(full=False))
    provider.clear_requests()

    cmd_etl(argparse.Namespace(full=True))

    assert provider.metadata == [UNIVERSE_STOCK]
    assert [ticker for ticker, _ in provider.prices] == config.all_tickers
    price_starts = dict(provider.prices)
    for ticker in [PORTFOLIO_STOCK, *PRICE_ONLY_TICKERS]:
        assert price_starts[ticker] == date(2026, 1, 3)
    assert price_starts[UNIVERSE_STOCK] == ETLPipeline.INITIAL_START_DATE
    assert provider.fundamentals == fundamental_requests(PORTFOLIO_STOCK, UNIVERSE_STOCK)


def test_missing_only_bootstrap_differs_from_explicit_metadata_refresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, provider: ProviderRecorder
) -> None:
    config = make_config(tmp_path)
    monkeypatch.setattr("src.main.load_config", lambda: config)
    cmd_etl(argparse.Namespace(full=False))
    set_metadata_last_updated(config, date.today() - timedelta(days=1))
    provider.clear_requests()

    cmd_etl(argparse.Namespace(full=False))
    assert provider.metadata == []

    provider.clear_requests()
    cmd_update_metadata(argparse.Namespace(full=False))
    assert provider.metadata == [PORTFOLIO_STOCK]

    provider.clear_requests()
    cmd_update_metadata(argparse.Namespace(full=False))
    assert provider.metadata == []


@pytest.mark.parametrize("full", [False, True], ids=["default", "full"])
def test_fundamentals_only_keeps_its_scope_and_excludes_price_only(
    full: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    provider: ProviderRecorder,
) -> None:
    config = make_config(tmp_path, portfolio_tickers=[PORTFOLIO_STOCK, FX_TICKER])
    provider.quote_types[FX_TICKER] = "EQUITY"
    monkeypatch.setattr("src.main.load_config", lambda: config)

    cmd_etl_fundamentals(argparse.Namespace(full=full))

    expected_metadata = config.all_tickers if full else config.portfolio_tickers
    expected_stocks = [PORTFOLIO_STOCK, UNIVERSE_STOCK] if full else [PORTFOLIO_STOCK]
    assert provider.metadata == expected_metadata
    assert provider.prices == []
    assert provider.fundamentals == fundamental_requests(*expected_stocks)
    for report_type in ReportType:
        assert not (
            config.settings.fundamentals_dir
            / report_type.value
            / f"fundamentals_{FX_TICKER}.parquet"
        ).exists()


def test_cli_prices_require_metadata_for_each_requested_ticker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, provider: ProviderRecorder
) -> None:
    config = make_config(
        tmp_path,
        portfolio_tickers=[PORTFOLIO_STOCK, UNIVERSE_STOCK],
        price_only_tickers=[],
    )
    provider.metadata_failures.add(UNIVERSE_STOCK)
    monkeypatch.setattr("src.main.load_config", lambda: config)

    cmd_etl(argparse.Namespace(full=False))

    assert provider.metadata == [PORTFOLIO_STOCK, UNIVERSE_STOCK]
    assert [ticker for ticker, _ in provider.prices] == [PORTFOLIO_STOCK]
    assert provider.fundamentals == fundamental_requests(PORTFOLIO_STOCK)
    assert provider.currency_requests == []
    assert not (config.settings.prices_dir / f"prices_{UNIVERSE_STOCK}.parquet").exists()


def test_admin_preserves_basic_portfolio_scope_and_partial_metadata_policy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, provider: ProviderRecorder
) -> None:
    config = make_config(tmp_path, portfolio_tickers=[PORTFOLIO_STOCK, UNIVERSE_STOCK])
    provider.metadata_failures.add(UNIVERSE_STOCK)
    monkeypatch.setattr("src.core.admin_engine.load_config", lambda: config)
    engine = AdminEngine(config_path=tmp_path / "portfolio-config")

    engine.update_portfolio_data("user")

    basic_tickers = [FX_TICKER, TREASURY_TICKER, "^FVX", "GC=F", "SI=F"]
    basic_count = len(basic_tickers)
    assert provider.metadata[:basic_count] == basic_tickers
    assert set(provider.metadata[basic_count:]) == {PORTFOLIO_STOCK, UNIVERSE_STOCK}
    assert [ticker for ticker, _ in provider.prices[:basic_count]] == basic_tickers
    assert {ticker for ticker, _ in provider.prices[basic_count:]} == {
        PORTFOLIO_STOCK,
        UNIVERSE_STOCK,
    }
    assert provider.currency_requests == [UNIVERSE_STOCK]
    assert provider.fundamentals == fundamental_requests(PORTFOLIO_STOCK)

    for ticker in [*basic_tickers, PORTFOLIO_STOCK, UNIVERSE_STOCK]:
        assert (config.settings.prices_dir / f"prices_{ticker}.parquet").exists()
    for report_type in ReportType:
        assert (
            config.settings.fundamentals_dir
            / report_type.value
            / f"fundamentals_{PORTFOLIO_STOCK}.parquet"
        ).exists()
        assert not (
            config.settings.fundamentals_dir
            / report_type.value
            / f"fundamentals_{UNIVERSE_STOCK}.parquet"
        ).exists()


def test_admin_initializes_one_new_ticker_on_a_fresh_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, provider: ProviderRecorder
) -> None:
    config = make_config(tmp_path)
    monkeypatch.setattr("src.core.admin_engine.load_config", lambda: config)
    engine = AdminEngine(config_path=tmp_path / "portfolio-config")

    engine.init_new_ticker(UNIVERSE_STOCK)

    assert provider.metadata == [UNIVERSE_STOCK]
    assert [ticker for ticker, _ in provider.prices] == [UNIVERSE_STOCK]
    assert provider.fundamentals == fundamental_requests(UNIVERSE_STOCK)
    for report_type in ReportType:
        assert (
            config.settings.fundamentals_dir
            / report_type.value
            / f"fundamentals_{UNIVERSE_STOCK}.parquet"
        ).exists()

    provider.clear_requests()
    engine.init_new_ticker(UNIVERSE_STOCK)
    assert provider.metadata == []
    assert provider.prices == []
    assert provider.fundamentals == []
