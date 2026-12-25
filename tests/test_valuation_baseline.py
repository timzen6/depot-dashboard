from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import polars as pl
import pytest
from pydantic import ValidationError

import src.app.logic.data_loader as data_loader_module
from src.analysis.valuation_baseline import (
    BASELINE_SCHEMA,
    CuratedAnchor,
    ValuationBaselineEngine,
    empty_baseline,
    reliable_model_references,
)
from src.app.logic.data_loader import _analysis_overrides
from src.config.landing_page import LandingPageConfig, load_landing_page_config

FIVE_MONTHS = [
    date(2026, 1, 31),
    date(2026, 2, 28),
    date(2026, 3, 31),
    date(2026, 4, 30),
    date(2026, 5, 31),
]
FIVE_REPORTS = [
    date(2025, 12, 31),
    date(2025, 12, 31),
    date(2026, 3, 31),
    date(2026, 3, 31),
    date(2026, 3, 31),
]
TWELVE_MONTHS = [
    date(2025, 10, 31),
    date(2025, 11, 30),
    date(2025, 12, 31),
    date(2026, 1, 31),
    date(2026, 2, 28),
    date(2026, 3, 31),
    date(2026, 4, 30),
    date(2026, 5, 31),
    date(2026, 6, 30),
    date(2026, 7, 31),
    date(2026, 8, 31),
    date(2026, 9, 30),
]
TWELVE_REPORTS = (
    [date(2025, 9, 30)] * 3
    + [date(2025, 12, 31)] * 3
    + [date(2026, 3, 31)] * 3
    + [date(2026, 6, 30)] * 3
)

ENRICHED_SCHEMA = {
    "ticker": pl.Utf8,
    "date": pl.Date,
    "close": pl.Float64,
    "currency": pl.Utf8,
    "pe_ratio": pl.Float64,
    "fcf_yield": pl.Float64,
    "eps": pl.Float64,
    "fcf_shares": pl.Float64,
    "metric_date": pl.Date,
    "fcf_metric_date": pl.Date,
    "valuation_source": pl.Utf8,
    "fcf_source": pl.Utf8,
    "eps_currency": pl.Utf8,
    "fcf_currency": pl.Utf8,
    "valuation_currency_status": pl.Utf8,
}


def price_row(
    day: date,
    pe: float | None,
    fcf_yield: float | None,
    report_date: date | None,
    **overrides: Any,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "ticker": "TEST",
        "date": day,
        "close": 100.0,
        "currency": "USD",
        "pe_ratio": pe,
        "fcf_yield": fcf_yield,
        "eps": 100.0 / pe if pe not in (None, 0) else None,
        "fcf_shares": 10.0,
        "metric_date": report_date,
        "fcf_metric_date": report_date,
        "valuation_source": "TTM" if report_date else "N/A",
        "fcf_source": "TTM" if report_date else "N/A",
        "eps_currency": "USD",
        "fcf_currency": "USD",
        "valuation_currency_status": "comparable",
    }
    row.update(overrides)
    return row


def enriched(rows: list[dict[str, Any]]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=ENRICHED_SCHEMA)


def history(
    pe_values: list[float | None],
    months: list[date],
    reports: list[date | None],
    fcf_values: list[float | None] | None = None,
    intramonth_rows: bool = True,
) -> pl.DataFrame:
    yields = fcf_values or [0.05] * len(pe_values)
    rows: list[dict[str, Any]] = []
    for pe, fcf_yield, month_end, report_date in zip(
        pe_values, yields, months, reports, strict=True
    ):
        dates = (
            [month_end.replace(day=1), month_end.replace(day=15), month_end]
            if intramonth_rows
            else [month_end]
        )
        rows.extend(price_row(day, pe, fcf_yield, report_date) for day in dates)
    return enriched(rows)


def history_with_current(
    sorted_values: list[float], current: float, *, metric: str = "pe_ratio"
) -> pl.DataFrame:
    remaining = list(sorted_values)
    remaining.remove(current)
    pe_values = (
        [10.0 + float(index) for index in range(12)]
        if metric == "fcf_yield"
        else [*remaining, current]
    )
    fcf_values = [*remaining, current] if metric == "fcf_yield" else None
    return history(pe_values, TWELVE_MONTHS, TWELVE_REPORTS, fcf_values)


def with_current_fundamentals(
    prices: pl.DataFrame,
    metric: str,
    source: str,
    age_days: int,
    as_of: date = TWELVE_MONTHS[-1],
) -> pl.DataFrame:
    report_column = "metric_date" if metric == "pe_ratio" else "fcf_metric_date"
    source_column = "valuation_source" if metric == "pe_ratio" else "fcf_source"
    report_date = as_of - timedelta(days=age_days)
    return prices.with_columns(
        pl.when(pl.col("date") == as_of)
        .then(pl.lit(report_date))
        .otherwise(pl.col(report_column))
        .alias(report_column),
        pl.when(pl.col("date") == as_of)
        .then(pl.lit(source))
        .otherwise(pl.col(source_column))
        .alias(source_column),
    )


def baseline_row(
    prices: pl.DataFrame,
    metric: str,
    as_of: date | None = None,
    overrides: dict[str, dict[str, CuratedAnchor]] | None = None,
    *,
    pe_good_quantile: float = 0.20,
    pe_fair_quantile: float = 0.50,
    pe_elevated_quantile: float = 0.65,
    fcf_good_quantile: float = 0.80,
    fcf_fair_quantile: float = 0.50,
    fcf_elevated_quantile: float = 0.35,
) -> dict[str, Any]:
    result = ValuationBaselineEngine().calculate(
        prices,
        as_of=as_of,
        overrides=overrides,
        pe_good_quantile=pe_good_quantile,
        pe_fair_quantile=pe_fair_quantile,
        pe_elevated_quantile=pe_elevated_quantile,
        fcf_good_quantile=fcf_good_quantile,
        fcf_fair_quantile=fcf_fair_quantile,
        fcf_elevated_quantile=fcf_elevated_quantile,
    )
    assert result.height == 2
    return result.filter(pl.col("metric") == metric).row(0, named=True)


def curated(good: float, fair: float, expiry: date = date(2027, 12, 31)) -> CuratedAnchor:
    return CuratedAnchor(
        good=good,
        fair=fair,
        rationale="Documented investment review",
        review_date=date(2026, 1, 31),
        expiry_date=expiry,
    )


def test_baseline_output_preserves_exact_35_column_contract() -> None:
    expected_columns = [
        "ticker",
        "metric",
        "as_of_date",
        "price_date",
        "price_currency",
        "current_value",
        "current_report_date",
        "current_source",
        "current_data_lag_days",
        "current_currency",
        "metadata_scale_mismatch",
        "p20",
        "p35",
        "p50",
        "p65",
        "p80",
        "observation_count",
        "first_observation_date",
        "last_observation_date",
        "report_count",
        "model_good",
        "model_fair",
        "model_reliable",
        "curated_good",
        "curated_fair",
        "curated_rationale",
        "curated_review_date",
        "curated_expiry_date",
        "curated_active",
        "good",
        "fair",
        "anchor_source",
        "current_eligible",
        "status",
        "diagnostic_flags",
    ]
    prices = history([float(value) for value in range(10, 33, 2)], TWELVE_MONTHS, TWELVE_REPORTS)

    result = ValuationBaselineEngine().calculate(prices)

    assert len(expected_columns) == 35
    assert result.columns == expected_columns
    assert result.schema == pl.Schema(BASELINE_SCHEMA)
    assert empty_baseline().schema == result.schema


def test_exact_quantiles_use_last_observation_per_month_through_as_of() -> None:
    prices = history(
        [10.0, 20.0, 30.0, 40.0, 50.0],
        FIVE_MONTHS,
        FIVE_REPORTS,
        [0.01, 0.02, 0.03, 0.04, 0.05],
    ).with_columns(
        pl.when(pl.col("date") == date(2026, 4, 1))
        .then(999.0)
        .otherwise(pl.col("pe_ratio"))
        .alias("pe_ratio")
    )
    after_as_of = enriched([price_row(date(2026, 6, 1), 1000.0, 0.5, date(2026, 3, 31))])
    prices = pl.concat([prices, after_as_of])

    pe = baseline_row(prices, "pe_ratio", as_of=date(2026, 5, 31))
    assert [pe[f"p{p}"] for p in (20, 35, 50, 65, 80)] == pytest.approx(
        [18.0, 24.0, 30.0, 36.0, 42.0]
    )
    assert pe["observation_count"] == 5
    assert pe["report_count"] == 2
    assert pe["first_observation_date"] == date(2026, 1, 31)
    assert pe["last_observation_date"] == date(2026, 5, 31)
    assert pe["model_good"] == pytest.approx(18.0)
    assert pe["model_fair"] == pytest.approx(30.0)

    fcf = baseline_row(prices, "fcf_yield", as_of=date(2026, 5, 31))
    assert [fcf[f"p{p}"] for p in (20, 35, 50, 65, 80)] == pytest.approx(
        [0.018, 0.024, 0.03, 0.036, 0.042]
    )
    assert fcf["model_good"] == pytest.approx(0.042)
    assert fcf["model_fair"] == pytest.approx(0.03)


def test_custom_anchor_quantiles_keep_fixed_display_spread() -> None:
    prices = history(
        [10.0, 20.0, 30.0, 40.0, 50.0],
        FIVE_MONTHS,
        FIVE_REPORTS,
        [0.01, 0.02, 0.03, 0.04, 0.05],
    )
    quantiles = {
        "pe_good_quantile": 0.10,
        "pe_fair_quantile": 0.70,
        "pe_elevated_quantile": 0.80,
        "fcf_good_quantile": 0.90,
        "fcf_fair_quantile": 0.40,
        "fcf_elevated_quantile": 0.30,
    }

    custom_pe = baseline_row(prices, "pe_ratio", **quantiles)
    custom_fcf = baseline_row(prices, "fcf_yield", **quantiles)
    default_pe = baseline_row(prices, "pe_ratio")
    default_fcf = baseline_row(prices, "fcf_yield")

    assert custom_pe["model_good"] == pytest.approx(14.0)
    assert custom_pe["model_fair"] == pytest.approx(38.0)
    assert custom_pe["good"] == pytest.approx(14.0)
    assert custom_pe["fair"] == pytest.approx(38.0)
    assert custom_fcf["model_good"] == pytest.approx(0.046)
    assert custom_fcf["model_fair"] == pytest.approx(0.026)
    assert custom_fcf["good"] == pytest.approx(0.046)
    assert custom_fcf["fair"] == pytest.approx(0.026)

    assert default_pe["model_good"] == pytest.approx(18.0)
    assert default_pe["model_fair"] == pytest.approx(30.0)
    assert default_fcf["model_good"] == pytest.approx(0.042)
    assert default_fcf["model_fair"] == pytest.approx(0.030)
    for metric in ("pe", "fcf"):
        custom = custom_pe if metric == "pe" else custom_fcf
        default = default_pe if metric == "pe" else default_fcf
        assert [custom[f"p{p}"] for p in (20, 35, 50, 65, 80)] == [
            default[f"p{p}"] for p in (20, 35, 50, 65, 80)
        ]


def test_five_year_and_as_of_boundaries_are_inclusive() -> None:
    prices = enriched(
        [
            price_row(date(2021, 12, 21), 999.0, 0.01, date(2021, 12, 1)),
            price_row(date(2021, 12, 22), 10.0, 0.01, date(2021, 12, 1)),
            price_row(date(2026, 12, 22), 20.0, 0.02, date(2026, 12, 1)),
            price_row(date(2026, 12, 23), 30.0, 0.03, date(2026, 12, 1)),
        ]
    )

    row = baseline_row(prices, "pe_ratio", as_of=date(2026, 12, 22))
    assert row["observation_count"] == 2
    assert row["p50"] == pytest.approx(15.0)
    assert row["first_observation_date"] == date(2021, 12, 22)
    assert row["last_observation_date"] == date(2026, 12, 22)
    assert row["price_date"] == date(2026, 12, 22)


def test_invalid_month_end_does_not_erase_last_valid_monthly_observation() -> None:
    prices = enriched(
        [
            price_row(date(2026, 1, 15), 10.0, 0.05, date(2025, 12, 31)),
            price_row(date(2026, 1, 31), -5.0, 0.05, date(2025, 12, 31)),
        ]
    )

    row = baseline_row(prices, "pe_ratio", as_of=date(2026, 1, 31))
    assert row["observation_count"] == 1
    assert row["first_observation_date"] == date(2026, 1, 15)
    assert row["p20"] == pytest.approx(10.0)
    assert row["current_value"] == -5.0
    assert row["status"] == "neutral"


def test_reliable_model_status_uses_metric_direction() -> None:
    prices = history(
        [float(value) for value in range(10, 33, 2)],
        TWELVE_MONTHS,
        TWELVE_REPORTS,
        [value / 100 for value in range(1, 13)],
    )

    pe = baseline_row(prices, "pe_ratio")
    assert pe["model_reliable"] is True
    assert pe["current_eligible"] is True
    assert pe["observation_count"] == 12
    assert pe["report_count"] == 4
    assert pe["model_good"] == pytest.approx(14.4)
    assert pe["model_fair"] == pytest.approx(21.0)
    assert pe["status"] == "outside"
    assert pe["diagnostic_flags"] == []

    fcf = baseline_row(prices, "fcf_yield")
    assert fcf["model_reliable"] is True
    assert fcf["current_eligible"] is True
    assert fcf["model_good"] == pytest.approx(0.098)
    assert fcf["model_fair"] == pytest.approx(0.065)
    assert fcf["status"] == "good"


@pytest.mark.parametrize(
    ("sorted_values", "current", "anchor", "expected"),
    [
        (
            [10.0, 11.0, 15.0, 15.0, 16.0, 18.0, 20.0, 22.0, 25.0, 30.0, 35.0, 40.0],
            15.0,
            "p20",
            "good",
        ),
        (
            [10.0, 11.0, 12.0, 13.0, 14.0, 18.0, 18.0, 20.0, 22.0, 25.0, 30.0, 35.0],
            18.0,
            "p50",
            "fair",
        ),
        (
            [10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0, 20.0, 20.0, 25.0, 30.0, 35.0],
            20.0,
            "p65",
            "elevated",
        ),
    ],
)
def test_model_pe_status_includes_exact_anchor_boundaries(
    sorted_values: list[float], current: float, anchor: str, expected: str
) -> None:
    row = baseline_row(history_with_current(sorted_values, current), "pe_ratio")

    assert row["current_value"] == pytest.approx(row[anchor])
    assert row["status"] == expected


def test_model_pe_status_is_outside_only_above_elevated() -> None:
    row = baseline_row(
        history_with_current(
            [10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0, 20.0, 20.0, 25.0, 30.0, 36.0],
            36.0,
        ),
        "pe_ratio",
    )

    assert row["current_value"] > row["p65"]
    assert row["status"] == "outside"


@pytest.mark.parametrize(
    ("sorted_values", "current", "anchor", "expected"),
    [
        (
            [0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08, 0.09, 0.09, 0.10, 0.11],
            0.09,
            "p80",
            "good",
        ),
        (
            [0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.06, 0.07, 0.08, 0.09, 0.10, 0.11],
            0.06,
            "p50",
            "fair",
        ),
        (
            [0.01, 0.02, 0.03, 0.04, 0.04, 0.05, 0.06, 0.07, 0.08, 0.09, 0.10, 0.11],
            0.04,
            "p35",
            "elevated",
        ),
    ],
)
def test_model_fcf_status_includes_exact_anchor_boundaries(
    sorted_values: list[float], current: float, anchor: str, expected: str
) -> None:
    row = baseline_row(
        history_with_current(sorted_values, current, metric="fcf_yield"), "fcf_yield"
    )

    assert row["current_value"] == pytest.approx(row[anchor])
    assert row["status"] == expected


def test_model_fcf_status_is_outside_only_below_elevated() -> None:
    row = baseline_row(
        history_with_current(
            [0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08, 0.09, 0.10, 0.11, 0.12],
            0.01,
            metric="fcf_yield",
        ),
        "fcf_yield",
    )

    assert row["current_value"] < row["p35"]
    assert row["status"] == "outside"


@pytest.mark.parametrize("metric", ["pe_ratio", "fcf_yield"])
@pytest.mark.parametrize(
    ("source", "fresh_age", "stale_age"),
    [("TTM", 180, 181), ("Annual", 430, 431)],
)
def test_source_aware_fundamental_staleness_boundaries(
    metric: str, source: str, fresh_age: int, stale_age: int
) -> None:
    prices = history([float(value) for value in range(10, 33, 2)], TWELVE_MONTHS, TWELVE_REPORTS)

    fresh = with_current_fundamentals(prices, metric, source, fresh_age)
    fresh_row = baseline_row(fresh, metric)
    assert fresh_row["current_data_lag_days"] == fresh_age
    assert fresh_row["current_eligible"] is True
    assert "stale_fundamentals" not in fresh_row["diagnostic_flags"]
    if metric == "fcf_yield" and source == "Annual":
        assert "annual_fcf_fallback" in fresh_row["diagnostic_flags"]

    stale = with_current_fundamentals(prices, metric, source, stale_age)
    stale_row = baseline_row(stale, metric)
    assert stale_row["current_data_lag_days"] == stale_age
    assert stale_row["current_eligible"] is False
    assert stale_row["status"] == "neutral"
    assert "stale_fundamentals" in stale_row["diagnostic_flags"]


@pytest.mark.parametrize("source", ["N/A", "Unknown"])
def test_unknown_fundamental_source_is_missing_and_ineligible(source: str) -> None:
    prices = history([float(value) for value in range(10, 33, 2)], TWELVE_MONTHS, TWELVE_REPORTS)
    prices = with_current_fundamentals(prices, "pe_ratio", source, 10)

    row = baseline_row(prices, "pe_ratio")
    assert row["current_eligible"] is False
    assert row["status"] == "neutral"
    assert "missing_fundamentals" in row["diagnostic_flags"]


def test_fcf_source_flags_distinguish_current_fallback_from_mixed_history() -> None:
    mixed = history(
        [float(value) for value in range(10, 33, 2)], TWELVE_MONTHS, TWELVE_REPORTS
    ).with_columns(
        pl.when(pl.col("date") <= date(2025, 12, 31))
        .then(pl.lit("Annual"))
        .otherwise(pl.lit("TTM"))
        .alias("fcf_source")
    )
    mixed_row = baseline_row(mixed, "fcf_yield")
    assert "mixed_fcf_source_history" in mixed_row["diagnostic_flags"]
    assert "annual_fcf_fallback" not in mixed_row["diagnostic_flags"]

    annual = mixed.with_columns(
        pl.when(pl.col("date") == TWELVE_MONTHS[-1])
        .then(pl.lit("Annual"))
        .otherwise(pl.col("fcf_source"))
        .alias("fcf_source")
    )
    annual_row = baseline_row(annual, "fcf_yield")
    assert "annual_fcf_fallback" in annual_row["diagnostic_flags"]


def test_consolidated_unknown_preserves_metric_specific_eligibility() -> None:
    prices = history(
        [float(value) for value in range(10, 33, 2)], TWELVE_MONTHS, TWELVE_REPORTS
    ).with_columns(
        pl.lit("unknown").alias("valuation_currency_status"),
        pl.lit(None, dtype=pl.Utf8).alias("fcf_currency"),
    )

    pe = baseline_row(prices, "pe_ratio")
    assert pe["observation_count"] == 12
    assert pe["current_eligible"] is True
    assert "currency_unknown" not in pe["diagnostic_flags"]

    fcf = baseline_row(prices, "fcf_yield")
    assert fcf["observation_count"] == 0
    assert fcf["current_eligible"] is False
    assert fcf["status"] == "neutral"
    assert "currency_unknown" in fcf["diagnostic_flags"]


def test_consolidated_mismatch_withholds_both_metrics() -> None:
    prices = history(
        [float(value) for value in range(10, 33, 2)], TWELVE_MONTHS, TWELVE_REPORTS
    ).with_columns(pl.lit("mismatch").alias("valuation_currency_status"))

    for metric in ("pe_ratio", "fcf_yield"):
        row = baseline_row(prices, metric)
        assert row["observation_count"] == 0
        assert row["current_eligible"] is False
        assert row["status"] == "neutral"
        assert "currency_mismatch" in row["diagnostic_flags"]


def test_sparse_and_tied_model_bands_are_neutral() -> None:
    sparse = history(
        [float(value) for value in range(10, 31, 2)],
        TWELVE_MONTHS[:11],
        TWELVE_REPORTS[:11],
    )
    sparse_row = baseline_row(sparse, "pe_ratio")
    assert sparse_row["model_reliable"] is False
    assert sparse_row["status"] == "neutral"
    assert "sparse_baseline" in sparse_row["diagnostic_flags"]

    tied = history([20.0] * 12, TWELVE_MONTHS, TWELVE_REPORTS)
    tied_row = baseline_row(tied, "pe_ratio")
    assert tied_row["model_reliable"] is False
    assert tied_row["status"] == "neutral"
    assert "tied_baseline" in tied_row["diagnostic_flags"]


@pytest.mark.parametrize(
    ("metric", "sorted_values", "current", "quantiles", "expected"),
    [
        (
            "pe_ratio",
            [10.0, 11.0, 12.0, 13.0, 14.0, 18.0, 18.0, 20.0, 22.0, 25.0, 30.0, 35.0],
            18.0,
            {"pe_fair_quantile": 0.50, "pe_elevated_quantile": 0.50},
            "fair",
        ),
        (
            "pe_ratio",
            [10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0, 20.0, 20.0, 25.0, 30.0, 36.0],
            36.0,
            {"pe_fair_quantile": 0.50, "pe_elevated_quantile": 0.50},
            "outside",
        ),
        (
            "fcf_yield",
            [0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.06, 0.07, 0.08, 0.09, 0.10, 0.11],
            0.06,
            {"fcf_fair_quantile": 0.50, "fcf_elevated_quantile": 0.50},
            "fair",
        ),
        (
            "fcf_yield",
            [0.01, 0.02, 0.03, 0.04, 0.04, 0.05, 0.06, 0.07, 0.08, 0.09, 0.10, 0.11],
            0.01,
            {"fcf_fair_quantile": 0.50, "fcf_elevated_quantile": 0.50},
            "outside",
        ),
    ],
)
def test_equal_fair_and_elevated_quantiles_allow_zero_width_band(
    metric: str,
    sorted_values: list[float],
    current: float,
    quantiles: dict[str, float],
    expected: str,
) -> None:
    prices = history_with_current(sorted_values, current, metric=metric)

    baselines = ValuationBaselineEngine().calculate(prices, **quantiles)
    row = baselines.filter(pl.col("metric") == metric).row(0, named=True)
    reference = reliable_model_references(baselines, metric)

    assert row["model_reliable"] is True
    assert row["model_fair"] == pytest.approx(row["p50"])
    assert "tied_baseline" not in row["diagnostic_flags"]
    assert row["status"] == expected
    assert reference.height == 1
    assert reference["model_p50"].item() == pytest.approx(row["p50"])


@pytest.mark.parametrize(
    ("metric", "sorted_values", "current"),
    [
        (
            "pe_ratio",
            [10.0, 11.0, 12.0, 13.0, 14.0, 20.0, 20.0, 20.0, 20.0, 25.0, 30.0, 35.0],
            20.0,
        ),
        (
            "fcf_yield",
            [0.01, 0.02, 0.03, 0.04, 0.04, 0.04, 0.04, 0.07, 0.08, 0.09, 0.10, 0.11],
            0.04,
        ),
    ],
)
def test_flat_fair_and_elevated_plateau_preserves_model_p50(
    metric: str, sorted_values: list[float], current: float
) -> None:
    prices = history_with_current(sorted_values, current, metric=metric)

    baselines = ValuationBaselineEngine().calculate(prices)
    row = baselines.filter(pl.col("metric") == metric).row(0, named=True)

    assert row["model_fair"] == pytest.approx(row["p50"])
    assert row["model_reliable"] is True
    assert "tied_baseline" not in row["diagnostic_flags"]
    assert row["status"] == "fair"
    assert reliable_model_references(baselines, metric).height == 1


def test_reliable_model_references_gate_p50_and_ignore_curated_anchors() -> None:
    prices = history([float(value) for value in range(10, 33, 2)], TWELVE_MONTHS, TWELVE_REPORTS)
    baselines = ValuationBaselineEngine().calculate(
        prices,
        overrides={"TEST": {"pe_ratio": curated(good=1.0, fair=2.0)}},
    )

    reference = reliable_model_references(baselines, "pe_ratio")

    assert reference.height == 1
    assert reference["model_p50"].item() == pytest.approx(21.0)
    assert {"good", "fair", "curated_good", "curated_fair"}.isdisjoint(reference.columns)
    assert reliable_model_references(
        ValuationBaselineEngine().calculate(history([20.0] * 12, TWELVE_MONTHS, TWELVE_REPORTS)),
        "pe_ratio",
    ).is_empty()
    assert reliable_model_references(empty_baseline(), "pe_ratio").is_empty()


def test_negative_fcf_yield_remains_in_sample_but_cannot_be_favorable() -> None:
    prices = history(
        [float(value) for value in range(10, 33, 2)],
        TWELVE_MONTHS,
        TWELVE_REPORTS,
        [value / 100 for value in range(1, 12)] + [-0.01],
    )

    row = baseline_row(prices, "fcf_yield")
    assert row["observation_count"] == 12
    assert row["p20"] == pytest.approx(0.022)
    assert row["current_value"] == -0.01
    assert row["current_eligible"] is False
    assert row["status"] == "neutral"
    assert "non_positive_fcf_yield" in row["diagnostic_flags"]


def test_extreme_pe_warning_does_not_filter_or_shorten_sample() -> None:
    prices = history(
        [10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0, 90.0, 300.0, 310.0, 320.0],
        TWELVE_MONTHS,
        TWELVE_REPORTS,
    )

    row = baseline_row(prices, "pe_ratio")
    assert row["observation_count"] == 12
    assert row["p80"] > 250
    assert row["status"] == "outside"
    assert "sustained_extreme_pe" in row["diagnostic_flags"]


def test_metadata_scale_mismatch_neutralizes_current_status_without_filtering_history() -> None:
    prices = history(
        [float(value) for value in range(10, 33, 2)],
        TWELVE_MONTHS,
        TWELVE_REPORTS,
        [value / 100 for value in range(1, 13)],
    ).with_columns(
        pl.when(pl.col("date") == TWELVE_MONTHS[-1])
        .then(320.0)
        .otherwise(None)
        .alias("metadata_trailing_pe"),
        pl.when(pl.col("date") == TWELVE_MONTHS[-1])
        .then(0.3125)
        .otherwise(None)
        .alias("metadata_trailing_eps"),
    )

    pe = baseline_row(prices, "pe_ratio")
    assert pe["observation_count"] == 12
    assert pe["metadata_scale_mismatch"] is True
    assert pe["current_eligible"] is False
    assert pe["status"] == "neutral"
    assert "metadata_scale_mismatch" in pe["diagnostic_flags"]

    fcf = baseline_row(prices, "fcf_yield")
    assert fcf["observation_count"] == 12
    assert fcf["metadata_scale_mismatch"] is True
    assert fcf["current_eligible"] is False
    assert fcf["status"] == "neutral"
    assert "metadata_scale_mismatch" in fcf["diagnostic_flags"]


def test_non_positive_eps_history_is_flagged_while_invalid_pe_is_excluded() -> None:
    prices = history(
        [-10.0] + [float(value) for value in range(10, 31, 2)],
        TWELVE_MONTHS,
        TWELVE_REPORTS,
    )

    row = baseline_row(prices, "pe_ratio")
    assert row["observation_count"] == 11
    assert row["first_observation_date"] == TWELVE_MONTHS[1]
    assert "non_positive_eps_history" in row["diagnostic_flags"]


def test_depressed_and_non_positive_eps_are_flagged() -> None:
    depressed = history(
        [10.0, 12.0, 14.0, 16.0, 18.0, 20.0, 22.0, 24.0, 26.0, 28.0, 30.0, 100.0],
        TWELVE_MONTHS,
        TWELVE_REPORTS,
    )
    depressed_row = baseline_row(depressed, "pe_ratio")
    assert "depressed_eps" in depressed_row["diagnostic_flags"]

    non_positive = history(
        [10.0, 12.0, 14.0, 16.0, 18.0, 20.0, 22.0, 24.0, 26.0, 28.0, 30.0, -10.0],
        TWELVE_MONTHS,
        TWELVE_REPORTS,
    )
    non_positive_row = baseline_row(non_positive, "pe_ratio")
    assert non_positive_row["status"] == "neutral"
    assert "non_positive_pe" in non_positive_row["diagnostic_flags"]
    assert "non_positive_eps" in non_positive_row["diagnostic_flags"]


def test_active_override_preserves_model_spread_and_records_active_source() -> None:
    prices = history([10.0, 20.0, 30.0, 40.0, 50.0], FIVE_MONTHS, FIVE_REPORTS)
    overrides = {"TEST": {"pe_ratio": curated(60.0, 70.0)}}

    row = baseline_row(prices, "pe_ratio", overrides=overrides)
    assert row["model_reliable"] is False
    assert row["model_good"] == pytest.approx(18.0)
    assert row["model_fair"] == pytest.approx(30.0)
    assert row["p20"] == pytest.approx(18.0)
    assert row["p80"] == pytest.approx(42.0)
    assert row["curated_good"] == 60.0
    assert row["curated_fair"] == 70.0
    assert row["curated_active"] is True
    assert row["good"] == 60.0
    assert row["fair"] == 70.0
    assert row["anchor_source"] == "curated"
    assert row["status"] == "good"


@pytest.mark.parametrize(
    ("current", "expected"),
    [
        (20.0, "fair"),
        (20.0001, "elevated"),
        (23.0, "elevated"),
        (23.0001, "outside"),
    ],
)
def test_curated_pe_elevated_band_ends_at_fifteen_percent(current: float, expected: str) -> None:
    prices = history([10.0, 20.0, 30.0, 40.0, current], FIVE_MONTHS, FIVE_REPORTS)

    row = baseline_row(
        prices,
        "pe_ratio",
        overrides={"TEST": {"pe_ratio": curated(good=10.0, fair=20.0)}},
    )

    assert row["anchor_source"] == "curated"
    assert row["status"] == expected


@pytest.mark.parametrize(
    ("current", "expected"),
    [
        (0.08, "good"),
        (0.05, "fair"),
        (0.049, "elevated"),
        (0.05 / 1.15, "elevated"),
        (0.05 / 1.15 - 0.000001, "outside"),
    ],
)
def test_curated_fcf_elevated_band_ends_at_fifteen_percent(current: float, expected: str) -> None:
    prices = history(
        [10.0, 20.0, 30.0, 40.0, 50.0],
        FIVE_MONTHS,
        FIVE_REPORTS,
        [0.06, 0.055, 0.052, 0.051, current],
    )

    row = baseline_row(
        prices,
        "fcf_yield",
        overrides={"TEST": {"fcf_yield": curated(good=0.08, fair=0.05)}},
    )

    assert row["anchor_source"] == "curated"
    assert row["status"] == expected


def test_expired_override_falls_back_to_model_anchors() -> None:
    prices = history([10.0, 20.0, 30.0, 40.0, 50.0], FIVE_MONTHS, FIVE_REPORTS)
    overrides = {"TEST": {"pe_ratio": curated(60.0, 70.0, expiry=date(2025, 12, 31))}}

    row = baseline_row(prices, "pe_ratio", overrides=overrides)
    assert row["curated_active"] is False
    assert row["curated_good"] == 60.0
    assert row["anchor_source"] == "model"
    assert row["good"] == pytest.approx(18.0)
    assert row["fair"] == pytest.approx(30.0)
    assert row["status"] == "neutral"


@pytest.mark.parametrize("case", ["stale", "non_positive", "mismatch", "scale"])
def test_override_cannot_make_ineligible_current_metric_actionable(case: str) -> None:
    prices = history([float(value) for value in range(10, 33, 2)], TWELVE_MONTHS, TWELVE_REPORTS)
    as_of = TWELVE_MONTHS[-1]
    if case == "stale":
        prices = prices.with_columns(
            pl.when(pl.col("date") == as_of)
            .then(pl.lit(date(2025, 1, 1)))
            .otherwise(pl.col("metric_date"))
            .alias("metric_date")
        )
    elif case == "non_positive":
        prices = prices.with_columns(
            pl.when(pl.col("date") == as_of)
            .then(-1.0)
            .otherwise(pl.col("pe_ratio"))
            .alias("pe_ratio"),
            pl.when(pl.col("date") == as_of).then(-1.0).otherwise(pl.col("eps")).alias("eps"),
        )
    elif case == "mismatch":
        prices = prices.with_columns(
            pl.when(pl.col("date") == as_of)
            .then(pl.lit("mismatch"))
            .otherwise(pl.col("valuation_currency_status"))
            .alias("valuation_currency_status"),
            pl.when(pl.col("date") == as_of)
            .then(pl.lit(None, dtype=pl.Float64))
            .otherwise(pl.col("pe_ratio"))
            .alias("pe_ratio"),
        )
    else:
        prices = prices.with_columns(
            pl.when(pl.col("date") == as_of)
            .then(320.0)
            .otherwise(None)
            .alias("metadata_trailing_pe"),
            pl.when(pl.col("date") == as_of)
            .then(0.3125)
            .otherwise(None)
            .alias("metadata_trailing_eps"),
        )

    row = baseline_row(
        prices,
        "pe_ratio",
        overrides={"TEST": {"pe_ratio": curated(40.0, 50.0)}},
    )
    assert row["curated_active"] is True
    assert row["current_eligible"] is False
    assert row["status"] == "neutral"


@pytest.mark.parametrize(("source", "age_days"), [("TTM", 181), ("Annual", 431)])
def test_curated_override_is_blocked_beyond_source_specific_staleness(
    source: str, age_days: int
) -> None:
    prices = history([float(value) for value in range(10, 33, 2)], TWELVE_MONTHS, TWELVE_REPORTS)
    prices = with_current_fundamentals(prices, "pe_ratio", source, age_days)

    row = baseline_row(
        prices,
        "pe_ratio",
        overrides={"TEST": {"pe_ratio": curated(40.0, 50.0)}},
    )
    assert row["curated_active"] is True
    assert row["current_data_lag_days"] == age_days
    assert row["current_eligible"] is False
    assert row["status"] == "neutral"
    assert "stale_fundamentals" in row["diagnostic_flags"]


def test_unenriched_raw_prices_return_an_empty_baseline() -> None:
    raw = pl.DataFrame(
        {
            "ticker": ["TEST"],
            "date": [date(2026, 1, 31)],
            "close": [100.0],
            "currency": ["USD"],
        }
    )
    assert ValuationBaselineEngine().calculate(raw).is_empty()


def test_config_normalizes_percent_yields() -> None:
    config = LandingPageConfig(
        watchlist_tickers=["MSFT"],
        valuation_overrides={
            "MSFT": {
                "pe_ratio": {
                    "good": 28.0,
                    "fair": 34.0,
                    "rationale": "Reviewed",
                    "review_date": date(2026, 1, 31),
                    "expiry_date": date(2027, 12, 31),
                },
                "fcf_yield": {
                    "good": 3.0,
                    "fair": 2.5,
                    "unit": "percent",
                    "rationale": "Reviewed",
                    "review_date": date(2026, 1, 31),
                    "expiry_date": date(2027, 12, 31),
                },
            }
        },
    )
    anchors = _analysis_overrides(config)["MSFT"]
    assert anchors["pe_ratio"].good == 28.0
    assert anchors["fcf_yield"].good == pytest.approx(0.03)
    assert anchors["fcf_yield"].fair == pytest.approx(0.025)
    assert LandingPageConfig().valuation_overrides == {}


def test_config_loads_valuation_baseline(tmp_path: Path) -> None:
    path = tmp_path / "landing_page.yaml"
    path.write_text(
        """
watchlist_tickers: [MSFT]
valuation_baseline:
  pe_good_quantile: 0.10
  pe_fair_quantile: 0.60
  pe_elevated_quantile: 0.70
  fcf_good_quantile: 0.90
  fcf_fair_quantile: 0.40
  fcf_elevated_quantile: 0.30
""",
        encoding="utf-8",
    )

    config = load_landing_page_config(path)

    assert config.watchlist_tickers == ["MSFT"]
    assert config.valuation_baseline.pe_good_quantile == 0.10
    assert config.valuation_baseline.pe_fair_quantile == 0.60
    assert config.valuation_baseline.pe_elevated_quantile == 0.70
    assert config.valuation_baseline.fcf_good_quantile == 0.90
    assert config.valuation_baseline.fcf_fair_quantile == 0.40
    assert config.valuation_baseline.fcf_elevated_quantile == 0.30


def test_valuation_baseline_quantile_defaults() -> None:
    config = LandingPageConfig().valuation_baseline
    assert config.pe_good_quantile == 0.20
    assert config.pe_fair_quantile == 0.50
    assert config.pe_elevated_quantile == 0.65
    assert config.fcf_good_quantile == 0.80
    assert config.fcf_fair_quantile == 0.50
    assert config.fcf_elevated_quantile == 0.35


@pytest.mark.parametrize(
    "section",
    [
        {"pe_good_quantile": 0.50, "pe_fair_quantile": 0.50},
        {"pe_good_quantile": 0.60, "pe_fair_quantile": 0.50},
        {"pe_fair_quantile": 0.70, "pe_elevated_quantile": 0.65},
        {"fcf_good_quantile": 0.50, "fcf_fair_quantile": 0.50},
        {"fcf_good_quantile": 0.40, "fcf_fair_quantile": 0.50},
        {"fcf_fair_quantile": 0.40, "fcf_elevated_quantile": 0.45},
        {"pe_good_quantile": 0.0},
        {"pe_fair_quantile": 1.0},
        {"pe_elevated_quantile": 0.0},
        {"pe_elevated_quantile": 1.0},
        {"fcf_good_quantile": 0.0},
        {"fcf_fair_quantile": 1.0},
        {"fcf_elevated_quantile": 0.0},
        {"fcf_elevated_quantile": 1.0},
    ],
)
def test_invalid_valuation_baseline_quantiles_are_rejected(section: dict[str, float]) -> None:
    with pytest.raises(ValidationError):
        LandingPageConfig(valuation_baseline=section)


def test_quantile_ordering_allows_equal_fair_and_elevated_quantiles() -> None:
    config = LandingPageConfig(
        valuation_baseline={
            "pe_fair_quantile": 0.60,
            "pe_elevated_quantile": 0.60,
            "fcf_fair_quantile": 0.40,
            "fcf_elevated_quantile": 0.40,
        }
    )

    assert config.valuation_baseline.pe_fair_quantile == 0.60
    assert config.valuation_baseline.fcf_fair_quantile == 0.40


@pytest.mark.parametrize(
    "payload",
    [
        {"unknown": True},
        {"valuation_baseline": {"unknown": 0.5}},
        {
            "watchlist_tickers": ["MSFT"],
            "valuation_overrides": {"MSFT": {"unknown": {}}},
        },
        {
            "watchlist_tickers": ["MSFT"],
            "valuation_overrides": {
                "MSFT": {
                    "pe_ratio": {
                        "good": 20.0,
                        "fair": 25.0,
                        "rationale": "Reviewed",
                        "review_date": date(2026, 1, 31),
                        "expiry_date": date(2027, 12, 31),
                        "unknown": True,
                    }
                }
            },
        },
    ],
)
def test_unknown_config_keys_are_rejected_at_every_level(payload: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        LandingPageConfig(**payload)


@pytest.mark.parametrize(
    "overrides",
    [
        {
            "MSFT": {
                "pe_ratio": {
                    "good": 35.0,
                    "fair": 30.0,
                    "rationale": "Invalid",
                    "review_date": date(2026, 1, 31),
                    "expiry_date": date(2027, 12, 31),
                }
            }
        },
        {
            "MSFT": {
                "fcf_yield": {
                    "good": 2.0,
                    "fair": 3.0,
                    "unit": "percent",
                    "rationale": "Invalid",
                    "review_date": date(2026, 1, 31),
                    "expiry_date": date(2027, 12, 31),
                }
            }
        },
        {
            "MSFT": {
                "pe_ratio": {
                    "good": 0.0,
                    "fair": 30.0,
                    "rationale": "Invalid",
                    "review_date": date(2026, 1, 31),
                    "expiry_date": date(2027, 12, 31),
                }
            }
        },
        {
            "MSFT": {
                "pe_ratio": {
                    "good": 20.0,
                    "fair": 30.0,
                    "rationale": "Invalid",
                    "review_date": date(2028, 1, 31),
                    "expiry_date": date(2027, 12, 31),
                }
            }
        },
        {"UNKNOWN": {}},
    ],
)
def test_invalid_override_configs_are_rejected(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        LandingPageConfig(watchlist_tickers=["MSFT"], valuation_overrides=overrides)


def test_invalid_override_file_is_not_silently_accepted(tmp_path: Path) -> None:
    path = tmp_path / "invalid.yaml"
    path.write_text(
        """
watchlist_tickers: [MSFT]
valuation_overrides:
  MSFT:
    pe_ratio:
      good: 35.0
      fair: 30.0
      rationale: "Invalid ordering"
      review_date: 2026-01-31
      expiry_date: 2027-12-31
""",
        encoding="utf-8",
    )
    with pytest.raises(ValidationError):
        load_landing_page_config(path)


def test_unknown_yaml_key_is_not_silently_ignored(tmp_path: Path) -> None:
    path = tmp_path / "unknown.yaml"
    path.write_text("watchlist_tickers: [MSFT]\nunknown: true\n", encoding="utf-8")

    with pytest.raises(ValidationError):
        load_landing_page_config(path)


def test_load_data_reloads_landing_config_for_each_baseline_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw = data_loader_module.DashboardData(
        prices=pl.DataFrame(),
        fundamentals=pl.DataFrame(),
        metadata=pl.DataFrame(),
    )
    monkeypatch.setattr(data_loader_module, "_load_cached_raw_data", lambda *args: raw)
    monkeypatch.setattr(
        data_loader_module,
        "_calculate_metrics",
        lambda **kwargs: (kwargs["prices"], kwargs["fundamentals"]),
    )
    configs = [
        LandingPageConfig(watchlist_tickers=["TEST"]),
        LandingPageConfig(
            watchlist_tickers=["TEST"],
            valuation_baseline={
                "pe_good_quantile": 0.10,
                "pe_fair_quantile": 0.70,
                "pe_elevated_quantile": 0.80,
                "fcf_good_quantile": 0.90,
                "fcf_fair_quantile": 0.40,
                "fcf_elevated_quantile": 0.30,
            },
            valuation_overrides={
                "TEST": {
                    "pe_ratio": {
                        "good": 20.0,
                        "fair": 25.0,
                        "rationale": "Fresh review",
                        "review_date": date(2026, 1, 31),
                        "expiry_date": date(2027, 12, 31),
                    }
                }
            },
        ),
    ]
    config_calls = 0

    def fake_load_config() -> LandingPageConfig:
        nonlocal config_calls
        config = configs[config_calls]
        config_calls += 1
        return config

    monkeypatch.setattr(data_loader_module, "load_landing_page_config", fake_load_config)

    class RecordingBaselineEngine:
        def __init__(self) -> None:
            self.calls: list[dict[str, dict[str, CuratedAnchor]]] = []
            self.quantile_calls: list[tuple[float, float, float, float, float, float]] = []

        def calculate(
            self,
            prices: pl.DataFrame,
            overrides: dict[str, dict[str, CuratedAnchor]],
            *,
            pe_good_quantile: float = 0.20,
            pe_fair_quantile: float = 0.50,
            pe_elevated_quantile: float = 0.65,
            fcf_good_quantile: float = 0.80,
            fcf_fair_quantile: float = 0.50,
            fcf_elevated_quantile: float = 0.35,
        ) -> pl.DataFrame:
            self.calls.append(overrides)
            self.quantile_calls.append(
                (
                    pe_good_quantile,
                    pe_fair_quantile,
                    pe_elevated_quantile,
                    fcf_good_quantile,
                    fcf_fair_quantile,
                    fcf_elevated_quantile,
                )
            )
            return empty_baseline()

    recorder = RecordingBaselineEngine()
    loader = object.__new__(data_loader_module.GlobalDataLoader)
    loader.config = SimpleNamespace(
        settings=SimpleNamespace(
            metadata_dir=Path("metadata"),
            prices_dir=Path("prices"),
            fundamentals_dir=Path("fundamentals"),
        )
    )
    loader.metrics_engine = object()
    loader.valuation_baseline_engine = recorder

    loader.load_data()
    loader.load_data()

    assert config_calls == 2
    assert recorder.calls[0] == {}
    assert recorder.calls[1]["TEST"]["pe_ratio"].good == 20.0
    assert recorder.quantile_calls == [
        (0.20, 0.50, 0.65, 0.80, 0.50, 0.35),
        (0.10, 0.70, 0.80, 0.90, 0.40, 0.30),
    ]


def test_example_config_loads_without_active_overrides() -> None:
    config = load_landing_page_config(Path("config/landing_page_example.yaml"))
    assert config.watchlist_tickers
    assert config.valuation_overrides == {}
    assert config.valuation_baseline.pe_good_quantile == 0.20
