"""Synthetic data for the dashboard and Startpage tests.

The harness keeps provider I/O and user YAML out of tests while preserving real page logic.
Fixed calendars and healthy/negative holdings guard rolling metrics, missing fundamentals,
and strict EUR/native behavior. AppTest swaps the prepared dashboard at its read boundary.
"""

from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl
import pytest

import src.app.logic.data_loader as data_loader_module
from src.analysis.fx import FXEngine
from src.analysis.portfolio import PortfolioEngine
from src.analysis.valuation_baseline import BASELINE_SCHEMA
from src.app.logic.data_loader import PreparedDashboard
from src.config.landing_page import LandingPageConfig
from src.config.models import Portfolio, PortfoliosConfig, PortfolioType, Position
from src.config.settings import AppSettings, Config, UniverseConfig
from src.core.domain_models import FINANCIAL_REPORT_SCHEMA
from src.research.dataset import MarketDataset


@dataclass
class AppHarness:
    data: MarketDataset
    config: Config
    portfolio: Portfolio
    landing_config: LandingPageConfig


SCREENER_COLUMNS = [
    "name",
    "close",
    "pe_ratio",
    "median_pe",
    "forward_pe",
    "fcf_yield",
    "roce",
    "ebit_margin",
    "revenue_growth_5y_avg",
    "valuation_badge",
]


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
        "fcf": 100.0,
        "fcf_shares": 100.0,
        "fcf_currency": "USD",
        "fcf_source": "TTM",
        "fcf_metric_date": day,
        "dividend_yield": 0.02,
        "data_lag_days": 5,
        "valuation_source": "TTM",
        "peg_ratio": 1.2,
        "pegy_ratio": 1.5,
        "diluted_average_shares": 100.0,
        "market_cap": close * 100.0,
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
                "market_cap": negative_close * 100.0,
                "pe_ratio": -5.0,
                "forward_pe": None,
                "fcf_yield": None,
                "fcf": None,
                "fcf_shares": None,
                "fcf_currency": "AUD",
                "fcf_source": "N/A",
                "fcf_metric_date": None,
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
                "revenue_growth_5y_avg": 0.10,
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


@pytest.fixture(name="app_harness")
def app_harness_fixture(tmp_path: Path) -> AppHarness:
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
            curated_dir=tmp_path / "curated" / "annual",
            etf_config_dir=tmp_path,
            default_portfolio="Quality Core",
            default_portfolio_filter=["Quality Core"],
        ),
        portfolios=PortfoliosConfig(portfolios={"qc_internal": portfolio}),
    )
    return AppHarness(
        data=MarketDataset(
            prices=_prices(),
            fundamentals=_fundamentals(),
            metadata=_metadata(),
            valuation_baselines=_valuation_baselines(),
        ),
        config=config,
        portfolio=portfolio,
        landing_config=LandingPageConfig(watchlist_tickers=["TEST"]),
    )


@pytest.fixture(name="mock_app_data")
def mock_app_data_fixture(
    monkeypatch: pytest.MonkeyPatch,
    app_harness: AppHarness,
) -> AppHarness:
    def prepared() -> PreparedDashboard:
        portfolio = app_harness.portfolio
        prices = app_harness.data.prices
        return PreparedDashboard(
            config=app_harness.config,
            landing_config=app_harness.landing_config,
            data=app_harness.data,
            portfolios={portfolio.name: portfolio},
            open_tickers={portfolio.name: PortfolioEngine().get_open_tickers(portfolio, prices)},
            fx_engine=FXEngine(prices),
        )

    monkeypatch.setattr(data_loader_module, "load_dashboard_data", prepared)
    return app_harness
