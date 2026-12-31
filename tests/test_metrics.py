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
from src.analysis.valuation_baseline import ValuationBaselineEngine

# ---------------------------------------------------------------------------
# Synthetic DataFrame builders
# ---------------------------------------------------------------------------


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
    # ebit override may be None (missing-value test) -> keep Float64, not Null
    return pl.DataFrame([row], schema_overrides={"ebit": pl.Float64})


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
    return pl.DataFrame([row])


def make_metadata_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "ticker": ["TEST"],
            "forward_pe": [20.0],
            "forward_eps": [1.5],
            "trailing_eps": [1.4],
            "trailing_pe": [20.0],
            "trailing_peg_ratio": [1.5],
            "revenue_growth": [0.05],
        }
    )


def make_annual_df(**overrides: Any) -> pl.DataFrame:
    """Annual report: FCF=50, shares=10 -> FCF per share = 5."""
    row: dict[str, Any] = {
        "ticker": "TEST",
        "report_date": date(2025, 12, 31),
        "currency": "USD",
        "diluted_eps": 1.4,
        "diluted_average_shares": 10.0,
        "revenue": 100.0,
        "free_cash_flow": 50.0,
        "basic_average_shares": 10.0,
        "cash_dividends_paid": -10.0,
    }
    row.update(overrides)
    # free_cash_flow override may be None (missing-value test) -> keep Float64, not Null
    return pl.DataFrame([row], schema_overrides={"free_cash_flow": pl.Float64})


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


def test_roce_division_by_zero_yields_null() -> None:
    # capital employed = 200 - 200 = 0
    df = make_fundamentals_df(total_current_liabilities=200.0)
    roce = MetricsEngine().calculate_fundamental_metrics(df)["roce"].item()
    assert roce is None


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


def test_ttm_share_counts_use_latest_non_null_quarter() -> None:
    quarterly = make_quarterly_df().with_columns(
        pl.when(pl.col("report_date") == date(2025, 12, 31))
        .then(None)
        .otherwise(pl.col("diluted_average_shares"))
        .alias("diluted_average_shares"),
        pl.when(pl.col("report_date") == date(2025, 12, 31))
        .then(None)
        .otherwise(pl.col("basic_average_shares"))
        .alias("basic_average_shares"),
    )

    result = MetricsEngine().calculate_valuation_metrics(
        metadata=make_metadata_df(),
        df_prices=make_prices_df(),
        df_annual=make_annual_df(),
        df_quarterly=quarterly,
    )

    row = result.row(0, named=True)
    assert row["valuation_source"] == "TTM"
    assert row["fcf_source"] == "TTM"
    assert row["fcf_shares"] == 10.0
    assert row["fcf_yield"] == pytest.approx(38.0 / 10.0 / 25.0)


def test_fcf_provenance_and_share_basis_are_independent_from_eps() -> None:
    annual = make_annual_df(report_date=date(2024, 12, 31))
    quarterly = make_quarterly_df().with_columns(
        pl.lit(None, dtype=pl.Float64).alias("free_cash_flow"),
        pl.lit(20.0).alias("diluted_average_shares"),
        pl.lit(20.0).alias("basic_average_shares"),
    )

    result = MetricsEngine().calculate_valuation_metrics(
        metadata=make_metadata_df(),
        df_prices=make_prices_df(),
        df_annual=annual,
        df_quarterly=quarterly,
    )
    row = result.row(0, named=True)
    assert row["valuation_source"] == "TTM"
    assert row["fcf_source"] == "Annual"
    assert row["metric_date"] == date(2025, 12, 31)
    assert row["fcf_metric_date"] == date(2024, 12, 31)
    assert row["data_lag_days"] == 2
    assert row["fcf_data_lag_days"] == 367
    assert row["diluted_average_shares"] == 20.0
    assert row["fcf_shares"] == 10.0
    assert row["fcf_yield"] == pytest.approx(0.2)


def test_fresh_annual_report_replaces_stale_ttm_for_pe_and_fcf() -> None:
    report_date = date(2026, 3, 31)
    annual = make_annual_df(
        report_date=report_date,
        diluted_eps=2.0,
        diluted_average_shares=10.0,
        basic_average_shares=10.0,
        free_cash_flow=100.0,
    )
    quarterly = make_quarterly_df().with_columns(
        pl.Series(
            "report_date",
            [date(2025, 6, 30), date(2025, 9, 30), date(2025, 12, 31), report_date],
        ),
        pl.lit(1.0).alias("diluted_eps"),
        pl.lit(20.0).alias("diluted_average_shares"),
        pl.lit(20.0).alias("basic_average_shares"),
        pl.lit(10.0).alias("free_cash_flow"),
    )

    result = MetricsEngine().calculate_valuation_metrics(
        metadata=make_metadata_df(),
        df_prices=make_prices_df(date=date(2026, 12, 23)),
        df_annual=annual,
        df_quarterly=quarterly,
    )

    row = result.row(0, named=True)
    assert row["valuation_source"] == "Annual"
    assert row["fcf_source"] == "Annual"
    assert row["metric_date"] == report_date
    assert row["fcf_metric_date"] == report_date
    assert row["data_lag_days"] == 267
    assert row["fcf_data_lag_days"] == 267
    assert row["pe_ratio"] == pytest.approx(25.0 / 2.0)
    assert row["fcf_yield"] == pytest.approx(100.0 / 10.0 / 25.0)

    baselines = ValuationBaselineEngine().calculate(result)
    assert baselines.filter(pl.col("current_eligible")).height == 2


def test_missing_fcf_currency_only_withholds_fcf_ratio() -> None:
    annual = make_annual_df(currency=None, report_date=date(2024, 12, 31))
    quarterly = make_quarterly_df().with_columns(
        pl.lit(None, dtype=pl.Float64).alias("free_cash_flow")
    )

    result = MetricsEngine().calculate_valuation_metrics(
        metadata=make_metadata_df(),
        df_prices=make_prices_df(),
        df_annual=annual,
        df_quarterly=quarterly,
    )
    row = result.row(0, named=True)
    assert row["valuation_currency_status"] == "unknown"
    assert row["eps_currency"] == "USD"
    assert row["fcf_currency"] is None
    assert row["pe_ratio"] == pytest.approx(25.0 / 4.6)
    assert row["fcf_yield"] is None


def test_compatible_gbp_and_gbp_pence_are_normalized() -> None:
    prices = make_prices_df(
        ticker="TEST.L",
        currency="GBp",
        open=2500.0,
        high=2500.0,
        low=2500.0,
        close=2500.0,
        adj_close=2500.0,
    )
    # Local GBp fundamentals are already major-unit values; only the price is in pence.
    annual = make_annual_df(
        ticker="TEST.L",
        currency="GBp",
        diluted_eps=1.0,
        free_cash_flow=10.0,
    )
    metadata = make_metadata_df().with_columns(pl.lit("TEST.L").alias("ticker"))

    result = MetricsEngine().calculate_valuation_metrics(
        metadata=metadata,
        df_prices=prices,
        df_annual=annual,
    )
    row = result.row(0, named=True)
    assert row["close"] == 25.0
    assert row["eps"] == 1.0
    assert row["fcf"] == 10.0
    assert row["eps_currency"] == "GBP"
    assert row["fcf_currency"] == "GBP"
    assert row["valuation_currency_status"] == "comparable"
    assert row["pe_ratio"] == pytest.approx(25.0)
    assert row["fcf_yield"] == pytest.approx(0.04)


def test_valuation_metrics_accepts_close_only_prices() -> None:
    prices = pl.DataFrame(
        {
            "ticker": ["TEST"],
            "date": [date(2026, 1, 2)],
            "close": [2500.0],
            "currency": ["GBp"],
        }
    )

    result = MetricsEngine().calculate_valuation_metrics(
        metadata=make_metadata_df(),
        df_prices=prices,
        df_annual=make_annual_df(currency="GBp", diluted_eps=1.0),
    )

    row = result.row(0, named=True)
    assert row["close"] == 25.0
    assert row["currency"] == "GBP"
    assert row["pe_ratio"] == 25.0


def test_unresolved_currency_mismatch_withholds_valuation_ratios() -> None:
    annual = make_annual_df(currency="GBp", diluted_eps=1.0, free_cash_flow=10.0)

    result = MetricsEngine().calculate_valuation_metrics(
        metadata=make_metadata_df(),
        df_prices=make_prices_df(currency="USD", close=25.0),
        df_annual=annual,
    )
    row = result.row(0, named=True)
    assert row["currency"] == "USD"
    assert row["eps_currency"] == "GBP"
    assert row["fcf_currency"] == "GBP"
    assert row["valuation_currency_status"] == "mismatch"
    assert row["pe_ratio"] is None
    assert row["fcf_yield"] is None


def test_gbp_pence_price_with_major_unit_fundamentals_preserves_scale() -> None:
    engine = MetricsEngine()
    prices = make_prices_df(
        ticker="RIO.L",
        currency="GBp",
        open=6003.0,
        high=6003.0,
        low=6003.0,
        close=6003.0,
        adj_close=6003.0,
    )
    annual = make_annual_df(
        ticker="RIO.L",
        currency="GBp",
        net_income=9_966_000_000.0,
        diluted_eps=None,
        basic_eps=None,
        free_cash_flow=4_497_000_000.0,
        diluted_average_shares=1_624_781_958.0,
        basic_average_shares=1_624_781_958.0,
    )
    annual = engine.calculate_fundamental_metrics(annual)
    metadata = make_metadata_df().with_columns(pl.lit("RIO.L").alias("ticker"))

    result = engine.calculate_valuation_metrics(
        metadata=metadata,
        df_prices=prices,
        df_annual=annual,
    )
    row = result.row(0, named=True)
    expected_eps = 9_966_000_000.0 / 1_624_781_958.0
    assert row["close"] == 60.03
    assert row["eps"] == pytest.approx(expected_eps)
    assert row["fcf"] == 4_497_000_000.0
    assert row["pe_ratio"] == pytest.approx(60.03 / expected_eps)
    assert row["fcf_yield"] == pytest.approx(4_497_000_000.0 / 1_624_781_958.0 / 60.03)


def test_unrelated_mixed_report_currency_does_not_block_annual_fallback() -> None:
    annual = make_annual_df(ticker="CPG.L", currency="USD", diluted_eps=1.1)
    quarterly = pl.DataFrame(
        {
            "ticker": ["CPG.L"] * 4,
            "report_date": [
                date(2024, 9, 30),
                date(2025, 3, 31),
                date(2025, 9, 30),
                date(2026, 3, 31),
            ],
            "currency": ["GBp", "USD", "USD", "USD"],
            "period_type": ["quarterly"] * 4,
            "revenue": [None] * 4,
            "net_income": [None] * 4,
            "free_cash_flow": [None] * 4,
            "diluted_eps": [None] * 4,
            "diluted_average_shares": [1_697_000_000.0] * 4,
            "basic_average_shares": [1_697_000_000.0] * 4,
        }
    )
    metadata = make_metadata_df().with_columns(pl.lit("CPG.L").alias("ticker"))

    result = MetricsEngine().calculate_valuation_metrics(
        metadata=metadata,
        df_prices=make_prices_df(ticker="CPG.L", currency="USD", close=36.75),
        df_annual=annual,
        df_quarterly=quarterly,
    )

    row = result.row(0, named=True)
    assert row["valuation_source"] == "Annual"
    assert row["fcf_source"] == "Annual"
    assert row["valuation_currency_status"] == "comparable"
    assert row["pe_ratio"] == pytest.approx(36.75 / 1.1)
    assert row["fcf_yield"] == pytest.approx(50.0 / 10.0 / 36.75)
    assert "fundamental_currency_conflict" not in row
    assert "currency_annual" not in row
    assert "currency_ttm" not in row


def test_mixed_currency_ttm_window_falls_back_to_annual() -> None:
    quarterly = make_quarterly_df().with_columns(
        pl.Series("currency", ["USD", "USD", "GBp", "USD"])
    )
    ttm = TTMEngine().calculate_ttm_history(quarterly)
    assert ttm["currency_count"].item() == 2

    result = MetricsEngine().calculate_valuation_metrics(
        metadata=make_metadata_df(),
        df_prices=make_prices_df(),
        df_annual=make_annual_df(),
        df_quarterly=quarterly,
    )

    row = result.row(0, named=True)
    assert row["valuation_source"] == "Annual"
    assert row["fcf_source"] == "Annual"
    assert row["valuation_currency_status"] == "comparable"
    assert row["pe_ratio"] == pytest.approx(25.0 / 1.4)
    assert row["fcf_yield"] == pytest.approx(0.2)


def test_historical_price_currency_mismatch_is_row_scoped() -> None:
    prices = pl.concat(
        [
            make_prices_df(date=date(2025, 12, 31), currency="USD"),
            make_prices_df(currency="EUR"),
        ]
    )

    result = MetricsEngine().calculate_valuation_metrics(
        metadata=make_metadata_df(),
        df_prices=prices,
        df_annual=make_annual_df(currency="EUR"),
    )

    rows = result.sort("date").to_dicts()
    assert rows[0]["valuation_currency_status"] == "mismatch"
    assert rows[0]["pe_ratio"] is None
    assert rows[0]["fcf_yield"] is None
    assert rows[1]["valuation_currency_status"] == "comparable"
    assert rows[1]["pe_ratio"] == pytest.approx(25.0 / 1.4)
    assert rows[1]["fcf_yield"] == pytest.approx(0.2)


def test_unknown_fundamental_currency_withholds_valuation_ratios() -> None:
    result = MetricsEngine().calculate_valuation_metrics(
        metadata=make_metadata_df(),
        df_prices=make_prices_df(),
        df_annual=make_annual_df(currency=None),
    )
    row = result.row(0, named=True)
    assert row["valuation_currency_status"] == "unknown"
    assert row["pe_ratio"] is None
    assert row["fcf_yield"] is None
