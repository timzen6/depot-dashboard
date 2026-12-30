"""Offline contract tests for curated annual backfill and time-aligned valuation."""

import json
import os
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from pydantic import ValidationError

from src.analysis.coalescing import (
    CALIBRATION_SCHEMA,
    TimeAlignment,
    coalesce_annual_fundamentals,
    curated_yfinance_calibration,
    join_fundamentals_asof,
)
from src.analysis.metrics import MetricsEngine
from src.app.logic.data_loader import clear_dashboard_data, load_dashboard_data
from src.config.landing_page import LandingPageConfig
from src.config.settings import AppSettings
from src.core.curated_models import (
    CURATED_ANNUAL_SCHEMA,
    CURATED_PRIMITIVES,
    CuratedAnnualFile,
    curated_file_stamp,
    load_curated_annual,
)
from src.core.domain_models import FINANCIAL_REPORT_SCHEMA, STOCK_PRICE_SCHEMA
from src.research.dataset import load_market_dataset


def _curated_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "report_date": date(2024, 12, 31),
        "currency": "USD",
        "verified": True,
        "available_from": None,
        **dict.fromkeys(CURATED_PRIMITIVES),
    }
    row.update(overrides)
    return row


def _curated_frame(*rows: dict[str, Any]) -> pl.DataFrame:
    records = [{"ticker": "TEST", "period_type": "annual", **row} for row in rows]
    return pl.DataFrame(records, schema=CURATED_ANNUAL_SCHEMA)


def _provider_frame(**overrides: Any) -> pl.DataFrame:
    row: dict[str, Any] = dict.fromkeys(FINANCIAL_REPORT_SCHEMA)
    row.update(
        ticker="TEST",
        report_date=date(2024, 12, 31),
        period_type="annual",
        currency="USD",
    )
    row.update(overrides)
    return pl.DataFrame([row], schema=FINANCIAL_REPORT_SCHEMA)


def _write_curated(path: Path, *rows: dict[str, Any]) -> None:
    path.write_text(json.dumps({"reports": rows}, default=str), encoding="utf-8")


def test_curated_json_contract_uses_filename_and_rejects_unknown_or_missing_fields(
    tmp_path: Path,
) -> None:
    _write_curated(
        tmp_path / "RO.SW.json",
        _curated_row(report_date="2020-12-31", revenue=100.0, diluted_average_shares=10.0),
    )
    loaded = load_curated_annual(tmp_path)
    assert loaded.height == 1
    assert loaded.row(0, named=True)["ticker"] == "RO.SW"
    assert loaded.row(0, named=True)["report_date"] == date(2020, 12, 31)

    missing = _curated_row()
    del missing["ebit"]
    with pytest.raises(ValidationError):
        CuratedAnnualFile.model_validate({"reports": [missing]})
    with pytest.raises(ValidationError):
        CuratedAnnualFile.model_validate({"reports": [_curated_row(speculative=1)]})

    empty = load_curated_annual(tmp_path / "missing")
    assert empty.is_empty()
    assert empty.schema == CURATED_ANNUAL_SCHEMA


def test_provider_wins_while_verified_curated_backfills_missing_fields() -> None:
    provider = _provider_frame(revenue=100.0, net_income=10.0, gross_profit=40.0)
    curated = _curated_frame(
        _curated_row(
            report_date=date(2024, 12, 30),
            available_from=date(2025, 3, 15),
            revenue=999.0,
            net_income=999.0,
            ebit=20.0,
            diluted_average_shares=5.0,
        )
    )

    result = coalesce_annual_fundamentals(provider, curated)
    assert result.height == 1
    row = result.row(0, named=True)
    assert row["report_date"] == date(2024, 12, 31)
    assert row["available_from"] == date(2025, 3, 15)
    assert row["revenue"] == 100.0
    assert row["net_income"] == 10.0
    assert row["gross_profit"] == 40.0
    assert row["ebit"] == 20.0
    assert row["diluted_average_shares"] == 5.0
    assert row["fundamental_source"] == "mixed"


def test_unverified_rows_do_not_backfill_and_older_verified_periods_append() -> None:
    provider = _provider_frame(revenue=100.0)
    curated = _curated_frame(
        _curated_row(verified=False, revenue=999.0, ebit=99.0),
        _curated_row(report_date=date(2023, 12, 31), revenue=50.0, ebit=10.0),
    )

    result = coalesce_annual_fundamentals(provider, curated).sort("report_date")
    assert result.height == 2
    old, current = result.iter_rows(named=True)
    assert old["report_date"] == date(2023, 12, 31)
    assert old["revenue"] == 50.0
    assert old["fundamental_source"] == "curated_annual"
    assert current["revenue"] == 100.0
    assert current["ebit"] is None
    assert current["fundamental_source"] == "yfinance"


@pytest.mark.parametrize(
    ("curated_date", "expected_height"),
    [
        (date(2024, 1, 1), 1),  # Same report year, regardless of exact calendar date.
        (date(2025, 1, 2), 1),  # Cross-year 52/53-week tolerance.
        (date(2025, 1, 10), 2),
    ],
)
def test_fiscal_year_or_report_date_tolerance_prevents_duplicates(
    curated_date: date, expected_height: int
) -> None:
    result = coalesce_annual_fundamentals(
        _provider_frame(revenue=100.0),
        _curated_frame(_curated_row(report_date=curated_date, revenue=200.0)),
    )
    assert result.height == expected_height
    assert result.filter(pl.col("report_date") == date(2024, 12, 31))["revenue"].item() == 100.0


def test_point_in_time_uses_default_publication_lag_and_period_aligned_uses_report_date() -> None:
    prices = pl.DataFrame(
        {
            "ticker": ["TEST"] * 3,
            "date": [date(2025, 1, 1), date(2025, 3, 30), date(2025, 3, 31)],
        }
    )
    annual = pl.DataFrame(
        {
            "ticker": ["TEST"],
            "report_date": [date(2024, 12, 31)],
            "available_from": [None],
            "value": [2.0],
        }
    )

    aligned = join_fundamentals_asof(prices, annual, TimeAlignment.PERIOD_ALIGNED)
    point_in_time = join_fundamentals_asof(prices, annual, TimeAlignment.POINT_IN_TIME)
    assert aligned["value"].to_list() == [2.0, 2.0, 2.0]
    assert point_in_time["value"].to_list() == [None, None, 2.0]
    assert point_in_time["report_date"].to_list() == [None, None, date(2024, 12, 31)]
    assert "_alignment_date" not in point_in_time.columns


def test_point_in_time_prefers_explicit_available_from() -> None:
    prices = pl.DataFrame({"ticker": ["TEST"] * 2, "date": [date(2025, 2, 14), date(2025, 2, 15)]})
    annual = pl.DataFrame(
        {
            "ticker": ["TEST"],
            "report_date": [date(2024, 12, 31)],
            "available_from": [date(2025, 2, 15)],
            "value": [2.0],
        }
    )
    result = join_fundamentals_asof(prices, annual, "point_in_time")
    assert result["value"].to_list() == [None, 2.0]


def test_empty_coalescing_calibration_and_join_preserve_schemas() -> None:
    merged = coalesce_annual_fundamentals(
        pl.DataFrame(schema=FINANCIAL_REPORT_SCHEMA),
        pl.DataFrame(schema=CURATED_ANNUAL_SCHEMA),
    )
    assert merged.is_empty()
    assert merged.columns == [*FINANCIAL_REPORT_SCHEMA, "fundamental_source"]
    for name, dtype in FINANCIAL_REPORT_SCHEMA.items():
        assert merged.schema[name] == dtype
    assert merged.schema["fundamental_source"] == pl.Utf8

    calibration = curated_yfinance_calibration(
        pl.DataFrame(schema=FINANCIAL_REPORT_SCHEMA),
        pl.DataFrame(schema=CURATED_ANNUAL_SCHEMA),
    )
    assert calibration.is_empty()
    assert calibration.schema == CALIBRATION_SCHEMA

    joined = join_fundamentals_asof(
        pl.DataFrame(schema={"ticker": pl.Utf8, "date": pl.Date}),
        pl.DataFrame(schema={"ticker": pl.Utf8, "report_date": pl.Date, "value": pl.Float64}),
        "point_in_time",
    )
    assert joined.is_empty()
    assert joined.schema["report_date"] == pl.Date
    assert joined.schema["value"] == pl.Float64


def test_overlap_calibration_reports_raw_differences_without_requiring_verification() -> None:
    result = curated_yfinance_calibration(
        _provider_frame(revenue=100.0),
        _curated_frame(
            _curated_row(
                report_date=date(2025, 1, 2),
                verified=False,
                revenue=101.0,
                ebit=20.0,
            ),
            _curated_row(report_date=date(2020, 12, 31), revenue=50.0),
        ),
    )
    assert set(result["report_date"].to_list()) == {date(2024, 12, 31)}
    revenue = result.filter(pl.col("primitive") == "revenue").row(0, named=True)
    assert revenue["difference"] == 1.0
    assert revenue["verified"] is False
    ebit = result.filter(pl.col("primitive") == "ebit").row(0, named=True)
    assert ebit["yfinance_value"] is None
    assert ebit["curated_value"] == 20.0
    assert ebit["difference"] is None


def test_metrics_valuation_alignment_is_opt_in() -> None:
    prices = pl.DataFrame(
        [
            {
                "ticker": "TEST",
                "date": report_date,
                "currency": "USD",
                "open": 25.0,
                "high": 26.0,
                "low": 24.0,
                "close": 25.0,
                "adj_close": 25.0,
                "volume": 1_000,
                "dividend": 0.0,
                "stock_splits": 0.0,
            }
            for report_date in (date(2025, 1, 1), date(2025, 3, 31))
        ],
        schema=STOCK_PRICE_SCHEMA,
    )
    metadata = pl.DataFrame(
        {
            "ticker": ["TEST"],
            "forward_pe": [20.0],
            "forward_eps": [2.0],
            "trailing_eps": [2.0],
            "trailing_pe": [12.5],
            "trailing_peg_ratio": [1.0],
            "revenue_growth": [0.0],
        }
    )
    annual = _provider_frame(
        diluted_eps=2.0,
        diluted_average_shares=5.0,
        revenue=100.0,
        free_cash_flow=50.0,
        cash_dividends_paid=-10.0,
    )
    engine = MetricsEngine()

    default = engine.calculate_valuation_metrics(metadata, prices, annual)
    point_in_time = engine.calculate_valuation_metrics(
        metadata, prices, annual, time_alignment="point_in_time"
    )
    assert default["pe_ratio"].to_list() == [12.5, 12.5]
    assert point_in_time["pe_ratio"].to_list() == [None, 12.5]


@pytest.mark.parametrize(
    ("assets", "liabilities", "ebit", "expected"),
    [
        (100.0, 100.0, 20.0, None),
        (100.0, 120.0, 20.0, None),
        (float("inf"), 0.0, 20.0, None),
        (float("nan"), 0.0, 20.0, None),
        (200.0, 100.0, -20.0, -0.2),
    ],
)
def test_roce_guards_only_invalid_denominators(
    assets: float, liabilities: float, ebit: float, expected: float | None
) -> None:
    result = MetricsEngine().calculate_fundamental_metrics(
        _provider_frame(
            total_assets=assets,
            total_current_liabilities=liabilities,
            ebit=ebit,
        )
    )
    actual = result["roce"].item()
    if expected is None:
        assert actual is None
    else:
        assert actual == pytest.approx(expected)


def test_allocation_ratios_reject_non_finite_denominators() -> None:
    result = MetricsEngine().calculate_fundamental_metrics(
        _provider_frame(
            free_cash_flow=float("inf"),
            net_income=float("inf"),
            cash_dividends_paid=-10.0,
            repurchase_of_capital_stock=-5.0,
        )
    )
    row = result.row(0, named=True)
    assert row["dividend_payout_ratio"] is None
    assert row["buyback_payout_ratio"] is None
    assert row["total_payout_ratio"] is None
    assert row["cash_conversion_ratio"] is None


def test_market_dataset_merges_before_metrics_and_stamps_curated_files(tmp_path: Path) -> None:
    settings = AppSettings(base_dir=tmp_path / "prod", curated_dir=tmp_path / "curated")
    settings.metadata_dir.mkdir(parents=True)
    settings.prices_dir.mkdir(parents=True)
    settings.fundamentals_dir.joinpath("annual").mkdir(parents=True)
    settings.curated_dir.mkdir()
    pl.DataFrame({"ticker": ["TEST"], "name": ["Test Co"]}).write_parquet(
        settings.metadata_dir / "asset_metadata.parquet"
    )
    _provider_frame(total_assets=200.0, total_current_liabilities=100.0).write_parquet(
        settings.fundamentals_dir / "annual" / "fundamentals_TEST.parquet"
    )
    _write_curated(settings.curated_dir / "TEST.json", _curated_row(ebit=20.0))

    dataset = load_market_dataset(settings, LandingPageConfig())
    row = dataset.fundamentals.row(0, named=True)
    assert row["ebit"] == 20.0
    assert row["roce"] == 0.2
    assert row["fundamental_source"] == "mixed"
    assert dataset.curated_stamp == curated_file_stamp(settings.curated_dir)


def test_curated_file_stamp_covers_add_edit_and_delete(tmp_path: Path) -> None:
    path = tmp_path / "TEST.json"
    assert curated_file_stamp(tmp_path) == ()
    _write_curated(path, _curated_row())
    added = curated_file_stamp(tmp_path)
    assert added

    _write_curated(path, _curated_row(revenue=100.0), _curated_row(report_date="2023-12-31"))
    assert curated_file_stamp(tmp_path) != added
    path.unlink()
    assert curated_file_stamp(tmp_path) == ()


def test_streamlit_cache_refreshes_when_curated_json_changes(tmp_path: Path) -> None:
    config_path = tmp_path / "config.yaml"
    market_dir = tmp_path / "market"
    curated_dir = tmp_path / "curated"
    config_path.write_text(
        "universe: {stocks: [TEST], price_only: []}\n"
        f"settings: {{base_dir: '{market_dir}', curated_dir: '{curated_dir}'}}\n",
        encoding="utf-8",
    )
    config_path.with_name("landing_page.yaml").write_text(
        "watchlist_tickers: [TEST]\n", encoding="utf-8"
    )
    metadata_dir = market_dir / "metadata"
    prices_dir = market_dir / "prices"
    annual_dir = market_dir / "fundamentals" / "annual"
    metadata_dir.mkdir(parents=True)
    prices_dir.mkdir(parents=True)
    annual_dir.mkdir(parents=True)
    curated_dir.mkdir()
    pl.DataFrame(
        {
            "ticker": ["TEST"],
            "name": ["Test Co"],
            "forward_pe": [20.0],
            "forward_eps": [2.0],
            "trailing_eps": [2.0],
            "trailing_pe": [12.5],
            "trailing_peg_ratio": [1.0],
            "revenue_growth": [0.0],
        }
    ).write_parquet(metadata_dir / "asset_metadata.parquet")
    price: dict[str, Any] = dict.fromkeys(STOCK_PRICE_SCHEMA)
    price.update(
        ticker="TEST",
        date=date(2026, 1, 2),
        currency="USD",
        open=25.0,
        high=26.0,
        low=24.0,
        close=25.0,
        adj_close=25.0,
        volume=1_000,
        dividend=0.0,
        stock_splits=0.0,
    )
    pl.DataFrame([price], schema=STOCK_PRICE_SCHEMA).write_parquet(prices_dir / "TEST.parquet")

    clear_dashboard_data()
    first = load_dashboard_data(config_path).data
    assert first.fundamentals.is_empty()

    curated_path = curated_dir / "TEST.json"
    _write_curated(
        curated_path,
        _curated_row(
            revenue=100.0,
            ebit=20.0,
            net_income=10.0,
            operating_cash_flow=60.0,
            capital_expenditure=-30.0,
            diluted_average_shares=5.0,
            total_assets=200.0,
            total_current_liabilities=100.0,
        ),
    )
    added = load_dashboard_data(config_path).data
    assert added.load_id != first.load_id
    assert added.fundamentals["roce"].item() == 0.2
    assert load_dashboard_data(config_path).data.load_id == added.load_id

    _write_curated(
        curated_path,
        _curated_row(
            revenue=100.0,
            ebit=40.0,
            net_income=10.0,
            operating_cash_flow=60.0,
            capital_expenditure=-30.0,
            diluted_average_shares=5.0,
            total_assets=200.0,
            total_current_liabilities=100.0,
        ),
    )
    stat = curated_path.stat()
    os.utime(curated_path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000))
    edited = load_dashboard_data(config_path).data
    assert edited.load_id != added.load_id
    assert edited.fundamentals["roce"].item() == 0.4
    clear_dashboard_data()
