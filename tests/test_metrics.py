"""Issue #42 — Core logic unit tests for the financial metrics engine.

Exact-value assertions for ROCE, FCF yield and TTM calculations on synthetic
Polars DataFrames, plus edge cases (division by zero, missing values).
"""

import math
from datetime import date
from typing import Any

import polars as pl
import pytest

from src.analysis.metrics import MetricsEngine
from src.analysis.ttm import TTMEngine

# ---------------------------------------------------------------------------
# Synthetic DataFrame builders
# ---------------------------------------------------------------------------

FUNDAMENTAL_FLOAT_COLS = [
    "total_assets",
    "total_current_liabilities",
    "total_equity",
    "total_debt",
    "long_term_debt",
    "short_term_debt",
    "cash_and_equivalents",
    "goodwill",
    "intangible_assets",
    "goodwill_and_intangible_assets",
    "operating_cash_flow",
    "capital_expenditure",
    "free_cash_flow",
    "cash_dividends_paid",
    "repurchase_of_capital_stock",
    "net_common_stock_issuance",
    "revenue",
    "gross_profit",
    "ebit",
    "net_income",
    "interest_expense",
    "basic_eps",
    "diluted_eps",
    "basic_average_shares",
    "diluted_average_shares",
]


def make_fundamentals_df(**overrides: Any) -> pl.DataFrame:
    """One annual report with known values: EBIT=20, capital employed=100."""
    row: dict[str, Any] = {
        "ticker": "TEST",
        "date": date(2025, 12, 31),
        "total_assets": 200.0,
        "total_current_liabilities": 100.0,
        "total_equity": 80.0,
        "total_debt": 40.0,
        "long_term_debt": 30.0,
        "short_term_debt": 10.0,
        "cash_and_equivalents": 20.0,
        "goodwill": 5.0,
        "intangible_assets": 5.0,
        "goodwill_and_intangible_assets": 10.0,
        "operating_cash_flow": 60.0,
        "capital_expenditure": -30.0,
        "free_cash_flow": 30.0,
        "cash_dividends_paid": -10.0,
        "repurchase_of_capital_stock": -5.0,
        "net_common_stock_issuance": -5.0,
        "revenue": 100.0,
        "gross_profit": 40.0,
        "ebit": 20.0,
        "net_income": 15.0,
        "interest_expense": 4.0,
        "basic_eps": 1.5,
        "diluted_eps": 1.4,
        "basic_average_shares": 10.0,
        "diluted_average_shares": 11.0,
    }
    row.update(overrides)
    return pl.DataFrame([row], schema_overrides={c: pl.Float64 for c in FUNDAMENTAL_FLOAT_COLS})


def make_prices_df(**overrides: Any) -> pl.DataFrame:
    row: dict[str, Any] = {
        "ticker": "TEST",
        "date": date(2026, 1, 2),
        "currency": "USD",
        "open": 25.0,
        "high": 26.0,
        "low": 24.0,
        "close": 25.0,
        "adj_close": 25.0,
        "volume": 1000,
        "dividend": 0.0,
        "stock_splits": 0.0,
    }
    row.update(overrides)
    return pl.DataFrame(
        [row],
        schema_overrides={
            c: pl.Float64
            for c in ["open", "high", "low", "close", "adj_close", "dividend", "stock_splits"]
        },
    )


def make_metadata_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "ticker": ["TEST"],
            "forward_pe": [20.0],
            "forward_eps": [1.5],
            "trailing_eps": [1.4],
            "trailing_peg_ratio": [1.5],
            "revenue_growth": [0.05],
        }
    )


def make_annual_df(**overrides: Any) -> pl.DataFrame:
    """Annual report: FCF=50, shares=10 -> FCF per share = 5."""
    row: dict[str, Any] = {
        "ticker": "TEST",
        "report_date": date(2025, 12, 31),
        "diluted_eps": 1.4,
        "diluted_average_shares": 10.0,
        "revenue": 100.0,
        "free_cash_flow": 50.0,
        "basic_average_shares": 10.0,
        "cash_dividends_paid": -10.0,
    }
    row.update(overrides)
    return pl.DataFrame(
        [row],
        schema_overrides={
            c: pl.Float64
            for c in [
                "diluted_eps",
                "diluted_average_shares",
                "revenue",
                "free_cash_flow",
                "basic_average_shares",
                "cash_dividends_paid",
            ]
        },
    )


def make_quarterly_df(
    revenue: list[float | None] | None = None,
    net_income: list[float | None] | None = None,
) -> pl.DataFrame:
    """Four quarters with known values (Q1..Q4 of 2025)."""
    if revenue is None:
        revenue = [100.0, 110.0, 120.0, 130.0]
    if net_income is None:
        net_income = [10.0, 11.0, 12.0, 13.0]
    return pl.DataFrame(
        {
            "ticker": ["TEST"] * 4,
            "report_date": [
                date(2025, 3, 31),
                date(2025, 6, 30),
                date(2025, 9, 30),
                date(2025, 12, 31),
            ],
            "currency": ["USD"] * 4,
            "period_type": ["quarterly"] * 4,
            "revenue": revenue,
            "net_income": net_income,
            "ebit": [15.0, 16.0, 17.0, 18.0],
            "free_cash_flow": [8.0, 9.0, 10.0, 11.0],
            "diluted_eps": [1.0, 1.1, 1.2, 1.3],
            "total_assets": [200.0, 210.0, 220.0, 230.0],
            "diluted_average_shares": [10.0, 10.0, 10.0, 10.0],
            "basic_average_shares": [10.0, 10.0, 10.0, 10.0],
        }
    )


# ---------------------------------------------------------------------------
# ROCE (via MetricsEngine.calculate_fundamental_metrics)
# ---------------------------------------------------------------------------


def test_roce_exact_value() -> None:
    result = MetricsEngine().calculate_fundamental_metrics(make_fundamentals_df())
    # capital employed = total assets 200 - current liabilities 100 = 100
    assert result["capital_employed"].item() == 100.0
    # ROCE = EBIT 20 / capital employed 100 = 0.2
    assert result["roce"].item() == 0.2


def test_roce_division_by_zero_yields_inf() -> None:
    # capital employed = 200 - 200 = 0
    df = make_fundamentals_df(total_current_liabilities=200.0)
    roce = MetricsEngine().calculate_fundamental_metrics(df)["roce"].item()
    assert roce is not None
    assert math.isinf(roce)


def test_roce_missing_ebit_yields_null() -> None:
    df = make_fundamentals_df(ebit=None)
    roce = MetricsEngine().calculate_fundamental_metrics(df)["roce"].item()
    assert roce is None


# ---------------------------------------------------------------------------
# FCF yield (via MetricsEngine.calculate_valuation_metrics)
# ---------------------------------------------------------------------------


def test_fcf_yield_exact_value() -> None:
    result = MetricsEngine().calculate_valuation_metrics(
        metadata=make_metadata_df(),
        df_prices=make_prices_df(),
        df_annual=make_annual_df(),
    )
    # FCF 50 / shares 10 = 5 per share; 5 / close 25 = 0.2
    assert result["fcf_yield"].item() == 0.2


def test_fcf_yield_division_by_zero_price_yields_inf() -> None:
    result = MetricsEngine().calculate_valuation_metrics(
        metadata=make_metadata_df(),
        df_prices=make_prices_df(close=0.0),
        df_annual=make_annual_df(),
    )
    fcf_yield = result["fcf_yield"].item()
    assert fcf_yield is not None
    assert math.isinf(fcf_yield)


def test_fcf_yield_missing_fcf_yields_null() -> None:
    result = MetricsEngine().calculate_valuation_metrics(
        metadata=make_metadata_df(),
        df_prices=make_prices_df(),
        df_annual=make_annual_df(free_cash_flow=None),
    )
    assert result["fcf_yield"].item() is None


# ---------------------------------------------------------------------------
# TTM (via TTMEngine.calculate_ttm_history)
# ---------------------------------------------------------------------------


def test_ttm_exact_values() -> None:
    result = TTMEngine().calculate_ttm_history(make_quarterly_df())
    # Only the 4th quarter has a full 4-quarter window
    assert result.height == 1
    row = result.row(0, named=True)
    # Flow metrics: rolling sum of the last 4 quarters
    assert row["revenue_ttm"] == 460.0
    assert row["net_income_ttm"] == 46.0
    assert row["ebit_ttm"] == 66.0
    assert row["free_cash_flow_ttm"] == 38.0
    assert row["diluted_eps_ttm"] == pytest.approx(4.6)
    # Point metric: last reported balance sheet value
    assert row["total_assets_ttm"] == 230.0


def test_ttm_requires_four_quarters() -> None:
    result = TTMEngine().calculate_ttm_history(make_quarterly_df()[:3])
    assert result.is_empty()


def test_ttm_rows_without_pnl_are_dropped() -> None:
    # A balance-sheet-only row (no revenue, no net income) cannot contribute to TTM
    df = make_quarterly_df(revenue=[100.0, 110.0, 120.0, None], net_income=[10.0, 11.0, 12.0, None])
    result = TTMEngine().calculate_ttm_history(df)
    assert result.is_empty()
