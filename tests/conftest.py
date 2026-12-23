"""Shared synthetic data and loader fakes for Streamlit AppTest integration tests.

The harness keeps provider I/O and user YAML out of tests while preserving real page logic.
Fixed calendars and healthy/negative holdings guard rolling metrics, missing fundamentals,
and strict EUR/native behavior. `app_harness` builds data; `mock_app_data` installs fakes.
"""

from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl
import pytest

import src.app.logic.data_loader as data_loader_module
import src.config.landing_page as landing_page_module
import src.core.etf_loader as etf_loader_module
from src.analysis.fx import FXEngine
from src.analysis.valuation_baseline import BASELINE_SCHEMA
from src.app.logic.data_loader import DashboardData
from src.config.landing_page import LandingPageConfig
from src.config.models import Portfolio, PortfoliosConfig, PortfolioType, Position
from src.config.settings import AppSettings, Config, UniverseConfig
from src.core.domain_models import FINANCIAL_REPORT_SCHEMA


@dataclass
class AppHarness:
    data: DashboardData
    config: Config
    portfolio: Portfolio
    landing_config: LandingPageConfig

    @property
    def portfolios(self) -> dict[str, Portfolio]:
        return {self.portfolio.name: self.portfolio}

    @property
    def portfolio_tickers(self) -> dict[str, list[str]]:
        return {self.portfolio.ui_name: sorted(self.portfolio.tickers)}


def _price_row(ticker: str, day: date, index: int) -> dict[str, object]:
    close = 100.0 + (index % 20) * 0.5 + index * 0.05
    return {
        "ticker": ticker,
        "date": day,
        "open": close - 1.0,
        "high": close + 2.0,
        "low": close - 2.0,
        "close": close,
        "adj_close": close,
        "volume": 1_000 + index,
        "dividend": 0.01,
        "stock_splits": 0.0,
        "currency": "USD",
        "pe_ratio": 20.0 + index % 5,
        "forward_pe": 18.0,
        "fcf_yield": 0.05,
        "dividend_yield": 0.02,
        "data_lag_days": 5,
        "valuation_source": "TTM",
        "peg_ratio": 1.2,
        "pegy_ratio": 1.5,
        "diluted_average_shares": 100.0,
        "rolling_dividend_sum": 2.0,
        "implied_eps_growth": 0.08,
    }


def _prices() -> pl.DataFrame:
    dates: list[date] = []
    day = date(2024, 1, 1)
    while len(dates) < 780:
        if day.weekday() < 5:
            dates.append(day)
        day += timedelta(days=1)
    rows = [_price_row("TEST", day, index) for index, day in enumerate(dates)]
    rows.extend(
        _price_row("EURUSD=X", day, index) | {"close": 1.25, "adj_close": 1.25}
        for index, day in enumerate(dates)
    )
    rows.append(_price_row("^TNX", dates[-1], 0) | {"close": 4.2, "adj_close": 4.2})

    negative_rows = []
    for index, day in enumerate(dates):
        row = _price_row("Z_NEGATIVE", day, index)
        negative_close = 50.0 - index % 10
        row.update(
            {
                "open": negative_close - 1.0,
                "high": negative_close + 2.0,
                "low": negative_close - 2.0,
                "close": negative_close,
                "adj_close": negative_close,
                "currency": "AUD",
                "pe_ratio": -5.0,
                "forward_pe": None,
                "fcf_yield": None,
                "dividend_yield": None,
                "data_lag_days": 200,
                "valuation_source": "N/A",
                "peg_ratio": None,
                "pegy_ratio": None,
                "implied_eps_growth": None,
            }
        )
        negative_rows.append(row)
    return pl.DataFrame([*rows, *negative_rows])


def _baseline_row(
    metric: str,
    current_value: float,
    quantiles: tuple[float, float, float, float, float],
    good: float,
    fair: float,
    status: str,
) -> dict[str, Any]:
    row: dict[str, Any] = {column: None for column in BASELINE_SCHEMA}
    row.update(
        {
            "ticker": "TEST",
            "metric": metric,
            "as_of_date": date(2026, 12, 31),
            "price_date": date(2026, 12, 31),
            "price_currency": "USD",
            "current_value": current_value,
            "current_report_date": date(2026, 12, 15),
            "current_source": "TTM",
            "current_data_lag_days": 16,
            "current_currency": "USD",
            "metadata_scale_mismatch": False,
            **dict(zip(("p20", "p35", "p50", "p65", "p80"), quantiles, strict=True)),
            "observation_count": 36,
            "first_observation_date": date(2024, 1, 31),
            "last_observation_date": date(2026, 12, 31),
            "report_count": 3,
            "model_good": good,
            "model_fair": fair,
            "model_reliable": True,
            "curated_active": False,
            "good": good,
            "fair": fair,
            "anchor_source": "model",
            "current_eligible": True,
            "status": status,
            "diagnostic_flags": [],
        }
    )
    return row


def _valuation_baselines() -> pl.DataFrame:
    return pl.DataFrame(
        [
            _baseline_row("pe_ratio", 24.0, (18.0, 19.0, 20.0, 22.0, 24.0), 19.0, 20.0, "outside"),
            _baseline_row(
                "fcf_yield",
                0.05,
                (0.03, 0.035, 0.04, 0.045, 0.05),
                0.045,
                0.04,
                "good",
            ),
        ],
        schema=BASELINE_SCHEMA,
    )


def _fundamentals() -> pl.DataFrame:
    rows = []
    for index, report_date in enumerate(
        [date(2024, 12, 31), date(2025, 12, 31), date(2026, 12, 15)]
    ):
        row: dict[str, object] = {name: None for name in FINANCIAL_REPORT_SCHEMA}
        row.update(
            {
                "ticker": "TEST",
                "date": report_date,
                "report_date": report_date,
                "period_type": "annual",
                "currency": "USD",
                "revenue": 1_000.0 + index * 100,
                "gross_profit": 400.0 + index * 40,
                "ebit": 200.0 + index * 20,
                "net_income": 100.0 + index * 10,
                "tax_provision": 25.0,
                "interest_expense": 5.0,
                "diluted_eps": 1.0 + index * 0.1,
                "basic_eps": 1.0 + index * 0.1,
                "operating_cash_flow": 120.0,
                "capital_expenditure": -20.0,
                "free_cash_flow": 100.0,
                "cash_dividends_paid": -30.0,
                "repurchase_of_capital_stock": -20.0,
                "net_common_stock_issuance": 0.0,
                "basic_average_shares": 100.0,
                "diluted_average_shares": 100.0,
                "share_issued": 100.0,
                "total_assets": 1_000.0,
                "total_current_liabilities": 200.0,
                "total_equity": 600.0,
                "long_term_debt": 100.0,
                "short_term_debt": 20.0,
                "cash_and_equivalents": 70.0,
                "total_debt": 120.0,
                "goodwill": 50.0,
                "intangible_assets": 30.0,
                "goodwill_and_other_intangible_assets": 80.0,
                "goodwill_and_intangible_assets": 80.0,
                "roce": 0.15,
                "rotce": 0.18,
                "gross_margin": 0.40,
                "ebit_margin": 0.20,
                "net_profit_margin": 0.10,
                "revenue_growth": 0.10,
                "net_income_growth": 0.08,
                "cash_conversion_ratio": 0.90,
                "total_payout_ratio": 0.50,
                "dividend_payout_ratio": 0.30,
                "buyback_payout_ratio": 0.20,
                "net_debt": 50.0,
                "net_debt_to_ebit": 0.25,
                "net_debt_to_ebitda": 0.20,
            }
        )
        rows.append(row)
    return pl.DataFrame(rows)


def _metadata() -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "ticker": "TEST",
                "name": "Test Corporation",
                "short_name": "Test Corp",
                "display_name": None,
                "asset_type": "stock",
                "currency": "USD",
                "sector": "Technology",
                "sector_raw": "Technology",
                "industry": "Software",
                "country": "United States",
                "exchange": "NASDAQ",
                "forward_pe": 18.0,
                "forward_eps": 6.0,
                "number_of_analyst_opinions": 10,
                "ebitda_margin": 0.25,
                "revenue_growth": 0.10,
                "earnings_growth": 0.08,
                "earnings_date": date(2027, 1, 15),
                "dividend_date": date(2027, 2, 15),
                "last_updated": date(2026, 12, 22),
                "trailing_pe": 20.0,
                "trailing_eps": 5.0,
                "trailing_peg_ratio": 1.2,
                "shares_outstanding": 100.0,
            },
            {
                "ticker": "Z_NEGATIVE",
                "name": "Negative Metrics Corp",
                "short_name": "Negative Corp",
                "display_name": None,
                "asset_type": "stock",
                "currency": "AUD",
                "sector": "Healthcare",
                "sector_raw": "Healthcare",
                "industry": "Biotechnology",
                "country": "Germany",
                "exchange": "Xetra",
                "forward_pe": None,
                "forward_eps": None,
                "number_of_analyst_opinions": 0,
                "ebitda_margin": None,
                "revenue_growth": None,
                "earnings_growth": None,
                "earnings_date": None,
                "dividend_date": None,
                "last_updated": date(2026, 12, 22),
                "trailing_pe": None,
                "trailing_eps": None,
                "trailing_peg_ratio": None,
                "shares_outstanding": 100.0,
            },
        ]
    )


@pytest.fixture
def app_harness(tmp_path: Path) -> AppHarness:
    portfolio = Portfolio(
        name="qc_internal",
        display_name="Quality Core",
        type=PortfolioType.ABSOLUTE,
        start_date="2026-01-01",
        positions=[
            Position(ticker="TEST", shares=2.0, group="Core"),
            Position(ticker="Z_NEGATIVE", shares=1.0, group="Core"),
        ],
    )
    config = Config(
        universe=UniverseConfig(
            stocks=["TEST", "Z_NEGATIVE"],
            price_only=["EURUSD=X", "^TNX"],
        ),
        settings=AppSettings(
            base_dir=tmp_path / "data",
            archive_dir=tmp_path / "archive",
            etf_config_dir=tmp_path / "empty-etfs",
            default_portfolio="Quality Core",
            default_portfolio_filter=["Quality Core"],
        ),
        portfolios=PortfoliosConfig(portfolios={"qc_internal": portfolio}),
    )
    return AppHarness(
        data=DashboardData(
            prices=_prices(),
            fundamentals=_fundamentals(),
            metadata=_metadata(),
            valuation_baselines=_valuation_baselines(),
        ),
        config=config,
        portfolio=portfolio,
        landing_config=LandingPageConfig.model_validate(
            {
                "watchlist_tickers": ["TEST"],
                "alerts": [
                    {
                        "ticker": "TEST",
                        "action": "buy",
                        "metric": "pe_ratio",
                        "fair_threshold": 30.0,
                        "good_threshold": 25.0,
                    }
                ],
                "price_alarms": [{"ticker": "TEST", "level_1": 90.0, "direction": "above"}],
            }
        ),
    )


@pytest.fixture
def mock_app_data(
    monkeypatch: pytest.MonkeyPatch,
    app_harness: AppHarness,
) -> AppHarness:
    harness = app_harness

    class FakeGlobalDataLoader:
        def __init__(self, config_path: Path = Path("config/config.yaml")) -> None:
            self.config = harness.config

        def load_data(self) -> DashboardData:
            return harness.data

        def load_portfolios(self) -> dict[str, Portfolio]:
            return harness.portfolios

    class FakeETFLoader:
        def __init__(self, config_dir: Path) -> None:
            self.config_dir = config_dir

        def get(self, ticker: str) -> None:
            return None

        def get_all_sectors(self) -> pl.DataFrame:
            return pl.DataFrame(
                schema={"ticker": pl.String, "category": pl.String, "weight": pl.Float64}
            )

        def get_all_countries(self) -> pl.DataFrame:
            return self.get_all_sectors()

        def get_all_top_holdings(self) -> pl.DataFrame:
            return pl.DataFrame(
                schema={
                    "etf_ticker": pl.String,
                    "holding_ticker": pl.String,
                    "holding_name": pl.String,
                    "weight": pl.Float64,
                }
            )

    def fake_load_all_stock_data() -> tuple[DashboardData, dict[str, list[str]], FXEngine]:
        return (
            harness.data,
            harness.portfolio_tickers,
            FXEngine(harness.data.prices, target_currency="EUR"),
        )

    monkeypatch.setattr(data_loader_module, "GlobalDataLoader", FakeGlobalDataLoader)
    monkeypatch.setattr(data_loader_module, "load_all_stock_data", fake_load_all_stock_data)
    monkeypatch.setattr(data_loader_module, "get_app_config", lambda: harness.config)
    monkeypatch.setattr(
        landing_page_module,
        "load_landing_page_config",
        lambda: harness.landing_config,
    )
    monkeypatch.setattr(etf_loader_module, "ETFLoader", FakeETFLoader)
    return harness
