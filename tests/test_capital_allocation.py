"""WI-72 — Capital Allocation & Cash Conversion Metrics tests.

Fast, deterministic unit tests (no live yfinance calls) covering:
- Mapper ingestion of buyback / net-issuance / dividend-alias cash flow fields
- MetricsEngine payout ratios & hardened cash conversion ratio (edge cases)
- TTMEngine flow aggregation of the new fields
- Screener snapshot integration (latest-row semantics)
"""

from datetime import date

import pandas as pd
import polars as pl
import pytest

from src.analysis.fx import FXEngine
from src.analysis.metrics import MetricsEngine
from src.analysis.ttm import TTMEngine
from src.app.logic.screener import prepare_screener_snapshot
from src.core.domain_models import ReportType
from src.core.mapper import map_fundamentals_to_domain

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _yf_pdf(metrics: dict[str, float], report_date: date) -> pd.DataFrame:
    """Build a single-period yfinance-style frame (metrics as rows, date as column)."""
    return pd.DataFrame({pd.Timestamp(report_date): metrics})


def _fundamentals_df(rows: list[dict]) -> pl.DataFrame:
    """Build a raw annual fundamentals frame; fills required base columns."""
    base = {
        "ticker": "T",
        "period_type": "annual",
        "currency": "EUR",
        "revenue": 10_000.0,
        "gross_profit": 5_000.0,
        "ebit": 3_000.0,
        "net_income": 2_000.0,
        "interest_expense": -100.0,
        "operating_cash_flow": 4_000.0,
        "capital_expenditure": -500.0,
        "free_cash_flow": None,
        "cash_dividends_paid": None,
        "repurchase_of_capital_stock": None,
        "net_common_stock_issuance": None,
        "basic_eps": None,
        "diluted_eps": None,
        "basic_average_shares": 1_000.0,
        "diluted_average_shares": 1_100.0,
        "total_assets": 50_000.0,
        "total_current_liabilities": 10_000.0,
        "total_equity": 30_000.0,
        "total_debt": 5_000.0,
        "long_term_debt": 4_000.0,
        "short_term_debt": 1_000.0,
        "cash_and_equivalents": 2_000.0,
        "goodwill": None,
        "intangible_assets": None,
        "goodwill_and_intangible_assets": None,
    }
    out = []
    for i, overrides in enumerate(rows):
        row = dict(base)
        row.update(overrides)
        row.setdefault("report_date", date(2025 + i, 12, 31))
        out.append(row)
    return pl.DataFrame(out)


RATIO_COLS = [
    "dividend_payout_ratio",
    "buyback_payout_ratio",
    "total_payout_ratio",
    "cash_conversion_ratio",
]


def pd_approx(expected: float) -> float:
    """pytest.approx with tight tolerance for ratio comparisons."""
    return pytest.approx(expected, abs=1e-9)


def _calc(rows: list[dict]) -> dict:
    """Run MetricsEngine on the given rows and return the first row as a dict."""
    df = MetricsEngine().calculate_fundamental_metrics(_fundamentals_df(rows))
    return df.select(RATIO_COLS + ["free_cash_flow"]).row(0, named=True)


# ---------------------------------------------------------------------------
# Mapper tests
# ---------------------------------------------------------------------------


def test_mapper_maps_buyback_and_net_issuance_with_raw_signs() -> None:
    pdf = _yf_pdf(
        {
            "Total Revenue": 10_000.0,
            "Net Income": 2_000.0,
            "Total Assets": 50_000.0,
            "Cash Dividends Paid": -1_000.0,
            "Repurchase Of Capital Stock": -2_000.0,
            "Net Common Stock Issuance": -2_500.0,
        },
        date(2025, 12, 31),
    )
    reports = map_fundamentals_to_domain(pdf, "TEST", ReportType.ANNUAL, "USD")
    assert len(reports) == 1
    r = reports[0]
    assert r.cash_dividends_paid == -1_000.0
    assert r.repurchase_of_capital_stock == -2_000.0
    assert r.net_common_stock_issuance == -2_500.0


def test_mapper_falls_back_to_common_stock_payments() -> None:
    pdf = _yf_pdf(
        {
            "Total Revenue": 10_000.0,
            "Net Income": 2_000.0,
            "Total Assets": 50_000.0,
            "Common Stock Payments": -1_500.0,
        },
        date(2025, 12, 31),
    )
    r = map_fundamentals_to_domain(pdf, "TEST", ReportType.ANNUAL, "USD")[0]
    assert r.repurchase_of_capital_stock == -1_500.0
    assert r.net_common_stock_issuance is None


def test_mapper_maps_singular_common_stock_dividend_paid_alias() -> None:
    pdf = _yf_pdf(
        {
            "Total Revenue": 10_000.0,
            "Net Income": 2_000.0,
            "Total Assets": 50_000.0,
            "Common Stock Dividend Paid": -800.0,
        },
        date(2025, 12, 31),
    )
    r = map_fundamentals_to_domain(pdf, "TEST", ReportType.ANNUAL, "USD")[0]
    assert r.cash_dividends_paid == -800.0


def test_mapper_preserves_positive_net_issuance_dilution() -> None:
    pdf = _yf_pdf(
        {
            "Total Revenue": 10_000.0,
            "Net Income": 2_000.0,
            "Total Assets": 50_000.0,
            "Net Common Stock Issuance": 39.0,
        },
        date(2025, 12, 31),
    )
    r = map_fundamentals_to_domain(pdf, "TEST", ReportType.ANNUAL, "USD")[0]
    assert r.net_common_stock_issuance == 39.0
    assert r.repurchase_of_capital_stock is None


# ---------------------------------------------------------------------------
# MetricsEngine tests
# ---------------------------------------------------------------------------


def test_happy_path_payout_and_cash_conversion() -> None:
    r = _calc(
        [
            dict(
                free_cash_flow=3_500.0,
                cash_dividends_paid=-1_000.0,
                repurchase_of_capital_stock=-700.0,
            )
        ]
    )
    assert r["dividend_payout_ratio"] == pd_approx(1_000.0 / 3_500.0)
    assert r["buyback_payout_ratio"] == pd_approx(700.0 / 3_500.0)
    assert r["total_payout_ratio"] == pd_approx(1_700.0 / 3_500.0)
    assert r["cash_conversion_ratio"] == pd_approx(3_500.0 / 2_000.0)


def test_negative_and_zero_fcf_yield_null_payouts() -> None:
    r = _calc(
        [
            dict(
                free_cash_flow=-100.0,
                net_income=-50.0,
                cash_dividends_paid=-1_000.0,
                repurchase_of_capital_stock=-700.0,
            )
        ]
    )
    assert all(r[c] is None for c in RATIO_COLS)

    r = _calc([dict(free_cash_flow=0.0, net_income=0.0, cash_dividends_paid=-1_000.0)])
    assert all(r[c] is None for c in RATIO_COLS)


def test_negative_or_zero_net_income_yields_null_cash_conversion() -> None:
    # even when FCF is also negative, cash conversion must be null (no misleading positive ratio)
    r = _calc([dict(free_cash_flow=-100.0, net_income=-50.0)])
    assert r["cash_conversion_ratio"] is None
    r = _calc([dict(free_cash_flow=100.0, net_income=0.0)])
    assert r["cash_conversion_ratio"] is None


def test_positive_ni_negative_fcf_gives_negative_cash_conversion() -> None:
    r = _calc([dict(free_cash_flow=-600.0, net_income=2_000.0, cash_dividends_paid=-1_000.0)])
    assert r["cash_conversion_ratio"] == pd_approx(-0.3)
    # payout ratios stay null when FCF <= 0
    assert r["total_payout_ratio"] is None
    assert r["dividend_payout_ratio"] is None


def test_buyback_fallback_from_net_common_stock_issuance() -> None:
    # 8001.T pattern: gross repurchase is null, net issuance is negative
    r = _calc(
        [
            dict(
                free_cash_flow=3_500.0,
                net_common_stock_issuance=-1_000.0,
                cash_dividends_paid=-500.0,
            )
        ]
    )
    assert r["buyback_payout_ratio"] == pd_approx(1_000.0 / 3_500.0)
    assert r["total_payout_ratio"] == pd_approx(1_500.0 / 3_500.0)


def test_positive_net_issuance_is_dilution_not_buyback() -> None:
    # SU.PA pattern: gross null, net issuance positive -> buyback payout 0.0
    r = _calc(
        [dict(free_cash_flow=4_588.0, net_common_stock_issuance=39.0, cash_dividends_paid=-2_191.0)]
    )
    assert r["buyback_payout_ratio"] == 0.0
    assert r["dividend_payout_ratio"] == pd_approx(2_191.0 / 4_588.0)
    assert r["total_payout_ratio"] == pd_approx(2_191.0 / 4_588.0)


def test_dividend_only_and_buyback_only_stocks() -> None:
    # SY1.DE: dividend only
    r = _calc([dict(free_cash_flow=561.0, cash_dividends_paid=-168.0)])
    assert r["dividend_payout_ratio"] == pd_approx(168.0 / 561.0)
    assert r["buyback_payout_ratio"] is None
    assert r["total_payout_ratio"] == pd_approx(168.0 / 561.0)

    # SNOW: buyback only
    r = _calc([dict(free_cash_flow=1_117.0, repurchase_of_capital_stock=-874.0)])
    assert r["dividend_payout_ratio"] is None
    assert r["buyback_payout_ratio"] == pd_approx(874.0 / 1_117.0)
    assert r["total_payout_ratio"] == pd_approx(874.0 / 1_117.0)

    # neither reported -> total payout null
    r = _calc([dict(free_cash_flow=1_000.0)])
    assert r["dividend_payout_ratio"] is None
    assert r["buyback_payout_ratio"] is None
    assert r["total_payout_ratio"] is None


def test_payout_above_100_percent_is_uncapped() -> None:
    # NOVO-B.CO FY25 pattern: dividends + buybacks exceed FCF
    r = _calc(
        [
            dict(
                free_cash_flow=29.0e9,
                cash_dividends_paid=-51.8e9,
                repurchase_of_capital_stock=-1.4e9,
            )
        ]
    )
    assert r["total_payout_ratio"] == pd_approx(53.2 / 29.0)
    assert r["total_payout_ratio"] > 1.0


def test_backwards_compatibility_with_old_parquet_schema() -> None:
    # old parquet files lack the two new buyback columns entirely
    df_old = _fundamentals_df([dict(free_cash_flow=3_500.0, cash_dividends_paid=-1_000.0)]).drop(
        "repurchase_of_capital_stock", "net_common_stock_issuance"
    )
    df = MetricsEngine().calculate_fundamental_metrics(df_old)
    r = df.select(RATIO_COLS).row(0, named=True)
    assert r["buyback_payout_ratio"] is None
    assert r["dividend_payout_ratio"] == pd_approx(1_000.0 / 3_500.0)
    assert r["total_payout_ratio"] == pd_approx(1_000.0 / 3_500.0)


def test_no_inf_or_nan_in_new_ratio_columns_on_synthetic_mix() -> None:
    rows = [
        dict(
            free_cash_flow=fcf,
            net_income=ni,
            cash_dividends_paid=div,
            repurchase_of_capital_stock=bb,
        )
        for fcf, ni, div, bb in [
            (3_500.0, 2_000.0, -1_000.0, -700.0),
            (-100.0, -50.0, -1_000.0, -700.0),
            (0.0, 0.0, -100.0, None),
            (-600.0, 2_000.0, None, -300.0),
            (1_000.0, -10.0, None, None),
        ]
    ]
    df = MetricsEngine().calculate_fundamental_metrics(_fundamentals_df(rows))
    for col in RATIO_COLS:
        s = df[col]
        assert s.dtype == pl.Float64
        assert s.is_infinite().sum() == 0
        assert s.is_nan().sum() == 0


# ---------------------------------------------------------------------------
# TTMEngine test
# ---------------------------------------------------------------------------


def test_ttm_sums_new_flow_metrics_over_four_quarters() -> None:
    dates = [
        date(2024, 3, 31),
        date(2024, 6, 30),
        date(2024, 9, 30),
        date(2024, 12, 31),
        date(2025, 3, 31),
        date(2025, 6, 30),
    ]
    rows = []
    for i, d in enumerate(dates):
        rows.append(
            {
                "ticker": "T",
                "report_date": d,
                "period_type": "quarterly",
                "currency": "USD",
                "revenue": 1_000.0 + i,
                "net_income": 100.0,
                "diluted_eps": 0.1,
                "diluted_average_shares": 1_000.0,
                "basic_average_shares": 1_000.0,
                "cash_dividends_paid": -10.0 * (i + 1),
                "repurchase_of_capital_stock": -100.0 * (i + 1),
                "net_common_stock_issuance": -50.0 * (i + 1),
            }
        )
    ttm = TTMEngine().calculate_ttm_history(pl.DataFrame(rows))
    last = ttm.filter(pl.col("report_date") == dates[-1])
    # last 4 quarters (i = 2..5): repurchase = -100*(3+4+5+6), net issuance = -50*(3+4+5+6)
    assert last["repurchase_of_capital_stock_ttm"].item() == -1_800.0
    assert last["net_common_stock_issuance_ttm"].item() == -900.0
    assert last["cash_dividends_paid_ttm"].item() == -180.0


# ---------------------------------------------------------------------------
# Screener logic test
# ---------------------------------------------------------------------------


def test_screener_snapshot_includes_latest_payout_and_cash_conversion() -> None:
    engine = MetricsEngine()
    raw_fund = _fundamentals_df(
        [
            # TICKA 2023: healthy; 2024: FCF turned negative -> latest payout must be null
            dict(
                ticker="TICKA",
                report_date=date(2023, 12, 31),
                revenue=10_000.0,
                free_cash_flow=1_000.0,
                cash_dividends_paid=-200.0,
                repurchase_of_capital_stock=-100.0,
                net_income=500.0,
            ),
            dict(
                ticker="TICKA",
                report_date=date(2024, 12, 31),
                revenue=11_000.0,
                free_cash_flow=-50.0,
                cash_dividends_paid=-200.0,
                repurchase_of_capital_stock=-100.0,
                net_income=500.0,
            ),
            # TICKB: single healthy year
            dict(
                ticker="TICKB",
                report_date=date(2024, 12, 31),
                revenue=20_000.0,
                free_cash_flow=2_000.0,
                cash_dividends_paid=-400.0,
                repurchase_of_capital_stock=-200.0,
                net_income=800.0,
            ),
        ]
    )
    df_fund = engine.calculate_fundamental_metrics(raw_fund)
    df_fund = engine.calculate_growth_metrics(
        df_fund, metric_columns=["revenue", "net_income", "diluted_eps", "basic_eps"]
    )

    df_prices = pl.DataFrame(
        [
            {
                "ticker": "TICKA",
                "date": date(2025, 1, 2),
                "currency": "EUR",
                "close": 10.0,
                "dividend_yield": 0.01,
                "fcf_yield": 0.05,
                "pe_ratio": 15.0,
                "data_lag_days": 5,
                "peg_ratio": 1.2,
                "pegy_ratio": 1.5,
            },
            {
                "ticker": "TICKB",
                "date": date(2025, 1, 2),
                "currency": "EUR",
                "close": 20.0,
                "dividend_yield": 0.02,
                "fcf_yield": 0.04,
                "pe_ratio": 20.0,
                "data_lag_days": 5,
                "peg_ratio": 1.5,
                "pegy_ratio": 1.8,
            },
        ]
    )
    df_metadata = pl.DataFrame(
        [
            {
                "ticker": "TICKA",
                "name": "A Corp",
                "country": "DE",
                "sector": "Tech",
                "forward_pe": 14.0,
            },
            {
                "ticker": "TICKB",
                "name": "B Corp",
                "country": "US",
                "sector": "Tech",
                "forward_pe": 19.0,
            },
        ]
    )
    fx_engine = FXEngine(df_prices)  # all EUR -> no FX rates needed, offline-safe

    snapshot = prepare_screener_snapshot(
        df_prices, df_fund, df_metadata, fx_engine, ["TICKA", "TICKB"]
    )

    assert "total_payout_ratio" in snapshot.columns
    assert "cash_conversion_ratio" in snapshot.columns
    assert {"fair_value", "upside", "pe_ratio_median"}.isdisjoint(snapshot.columns)

    row_a = snapshot.filter(pl.col("ticker") == "TICKA").row(0, named=True)
    assert row_a["median_pe"] is None
    assert row_a["median_fcf_yield"] is None
    # latest year had negative FCF -> payout null (not a stale 2023 ratio), CCR = -50/500
    assert row_a["total_payout_ratio"] is None
    assert row_a["cash_conversion_ratio"] == pd_approx(-0.1)

    row_b = snapshot.filter(pl.col("ticker") == "TICKB").row(0, named=True)
    assert row_b["total_payout_ratio"] == pd_approx(600.0 / 2_000.0)
    assert row_b["cash_conversion_ratio"] == pd_approx(2_000.0 / 800.0)
