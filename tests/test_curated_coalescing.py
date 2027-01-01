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
    coalesce_annual_fundamentals,
    curated_yfinance_calibration,
    join_fundamentals_asof,
)
from src.analysis.fx import FXEngine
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
from src.research.context import build_stock_context
from src.research.dataset import load_market_dataset


def _curated(**overrides: Any) -> dict[str, Any]:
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


def _provider(**overrides: Any) -> pl.DataFrame:
    row: dict[str, Any] = dict.fromkeys(FINANCIAL_REPORT_SCHEMA)
    row.update(ticker="TEST", report_date=date(2024, 12, 31), period_type="annual", currency="USD")
    row.update(overrides)
    return pl.DataFrame([row], schema=FINANCIAL_REPORT_SCHEMA)


def _write(path: Path, *rows: dict[str, Any]) -> None:
    path.write_text(json.dumps({"reports": rows}, default=str), encoding="utf-8")


def _prices(*dates: date) -> pl.DataFrame:
    rows = [("TEST", day, "USD", 25.0, 26.0, 24.0, 25.0, 25.0, 1_000, 0.0, 0.0) for day in dates]
    return pl.DataFrame(rows, schema=STOCK_PRICE_SCHEMA, orient="row")


def _metadata() -> pl.DataFrame:
    return pl.DataFrame({"ticker": ["TEST"], "name": ["Test Co"]}).with_columns(
        pl.lit(20.0).alias("forward_pe"),
        pl.lit(2.0).alias("forward_eps"),
        pl.lit(2.0).alias("trailing_eps"),
        pl.lit(12.5).alias("trailing_pe"),
        pl.lit(1.0).alias("trailing_peg_ratio"),
        pl.lit(0.0).alias("revenue_growth"),
    )


def _mkdirs(*paths: Path) -> None:
    for path in paths:
        path.mkdir(parents=True, exist_ok=True)


def _raw_curated(**overrides: Any) -> dict[str, Any]:
    values = dict(revenue=100.0, ebit=20.0, net_income=20.0, operating_cash_flow=100.0)
    values.update(capital_expenditure=-30.0, cash_dividends_paid=-7.0)
    values.update(repurchase_of_capital_stock=-7.0, diluted_average_shares=10.0)
    values.update(total_assets=200.0, total_current_liabilities=100.0, total_equity=100.0)
    values.update(total_debt=20.0, cash_and_equivalents=10.0)
    return _curated(**(values | overrides))


def _dashboard_fixture(root: Path) -> tuple[Path, Path]:
    market, curated = root / "market", root / "curated"
    config = root / "config.yaml"
    config.write_text(
        "universe: {stocks: [TEST], price_only: []}\n"
        f"settings: {{base_dir: '{market}', curated_dir: '{curated}'}}\n",
        encoding="utf-8",
    )
    landing = config.with_name("landing_page.yaml")
    landing.write_text("watchlist_tickers: [TEST]\n", encoding="utf-8")
    _mkdirs(market / "metadata", market / "prices", curated)
    _mkdirs(market / "fundamentals/annual")
    _metadata().write_parquet(market / "metadata/asset_metadata.parquet")
    _prices(date(2026, 1, 2)).write_parquet(market / "prices/TEST.parquet")
    return config, curated


def test_json_contract_and_empty_schema(tmp_path: Path) -> None:
    _write(tmp_path / "RO.SW.json", _curated(report_date="2020-12-31", revenue=100.0))
    loaded = load_curated_annual(tmp_path)
    assert loaded["ticker"].item() == "RO.SW"
    assert loaded["report_date"].item() == date(2020, 12, 31)
    assert loaded["revenue"].item() == 100.0
    missing = _curated()
    del missing["ebit"]
    for payload in ({"reports": [missing]}, {"reports": [_curated(speculative=1)]}):
        with pytest.raises(ValidationError):
            CuratedAnnualFile.model_validate(payload)
    empty = load_curated_annual(tmp_path / "missing")
    assert empty.is_empty() and empty.schema == CURATED_ANNUAL_SCHEMA


def test_provider_precedence_and_verified_backfill() -> None:
    curated = _curated(report_date=date(2024, 12, 30), available_from=date(2025, 3, 15))
    curated.update(revenue=999.0, net_income=999.0)
    curated.update(ebit=20.0, diluted_average_shares=5.0)
    result = coalesce_annual_fundamentals(
        _provider(revenue=100.0, net_income=10.0, gross_profit=40.0), _curated_frame(curated)
    )
    row = result.row(0, named=True)
    assert result.height == 1
    assert (row["revenue"], row["net_income"], row["gross_profit"]) == (100.0, 10.0, 40.0)
    assert (row["ebit"], row["diluted_average_shares"]) == (20.0, 5.0)
    assert row["fundamental_source"] == "mixed"
    assert (row["report_date"], row["available_from"]) == (date(2024, 12, 31), date(2025, 3, 15))


def test_unverified_rows_skip_and_older_verified_rows_append() -> None:
    result = coalesce_annual_fundamentals(
        _provider(revenue=100.0),
        _curated_frame(
            _curated(verified=False, revenue=999.0, ebit=99.0),
            _curated(report_date=date(2023, 12, 31), revenue=50.0, ebit=10.0),
        ),
    ).sort("report_date")
    old, current = result.iter_rows(named=True)
    assert result.height == 2
    assert (old["revenue"], old["fundamental_source"]) == (50.0, "curated_annual")
    assert current["revenue"] == 100.0 and current["ebit"] is None
    assert current["fundamental_source"] == "yfinance"


@pytest.mark.parametrize(
    ("curated_date", "height"),
    [
        (date(2024, 1, 1), 1),
        (date(2025, 1, 2), 1),
        (date(2025, 1, 10), 2),
    ],
)
def test_fiscal_year_or_date_tolerance_matching(curated_date: date, height: int) -> None:
    result = coalesce_annual_fundamentals(
        _provider(revenue=100.0), _curated_frame(_curated(report_date=curated_date, revenue=200.0))
    )
    assert result.height == height
    assert result.filter(pl.col("report_date") == date(2024, 12, 31))["revenue"].item() == 100.0


def test_matched_currency_mismatch_is_rejected() -> None:
    with pytest.raises(ValueError) as error:
        coalesce_annual_fundamentals(
            _provider(), _curated_frame(_curated(currency="CHF", ebit=20.0))
        )
    message = str(error.value)
    assert "Currency mismatch" in message and "USD" in message and "CHF" in message


@pytest.mark.parametrize(
    ("mode", "available", "expected"),
    [
        ("period_aligned", None, [2.0] * 5),
        ("point_in_time", None, [None, None, None, None, 2.0]),
        ("point_in_time", date(2025, 2, 15), [None, None, 2.0, 2.0, 2.0]),
    ],
)
def test_alignment_modes(mode: str, available: date | None, expected: list[float | None]) -> None:
    dates = [date(2025, 1, 1), date(2025, 2, 14), date(2025, 2, 15)]
    dates += [date(2025, 3, 30), date(2025, 3, 31)]
    annual = _provider(available_from=available).with_columns(pl.lit(2.0).alias("value"))
    result = join_fundamentals_asof(
        pl.DataFrame({"ticker": ["TEST"] * 5, "date": dates}), annual, mode
    )
    assert result["value"].to_list() == expected
    assert set(result.filter(pl.col("value").is_not_null())["report_date"]) == {date(2024, 12, 31)}
    assert "_alignment_date" not in result.columns


def test_empty_frames_preserve_schemas() -> None:
    provider = pl.DataFrame(schema=FINANCIAL_REPORT_SCHEMA)
    curated = pl.DataFrame(schema=CURATED_ANNUAL_SCHEMA)
    merged = coalesce_annual_fundamentals(provider, curated)
    assert merged.is_empty()
    assert dict(merged.schema) == {**FINANCIAL_REPORT_SCHEMA, "fundamental_source": pl.Utf8}
    calibration = curated_yfinance_calibration(provider, curated)
    assert calibration.is_empty() and calibration.schema == CALIBRATION_SCHEMA
    joined = join_fundamentals_asof(
        pl.DataFrame(schema={"ticker": pl.Utf8, "date": pl.Date}),
        pl.DataFrame(schema={"ticker": pl.Utf8, "report_date": pl.Date, "value": pl.Float64}),
        "point_in_time",
    )
    assert joined.is_empty() and joined.schema["value"] == pl.Float64


def test_overlap_calibration_reports_raw_differences() -> None:
    result = curated_yfinance_calibration(
        _provider(revenue=100.0),
        _curated_frame(
            _curated(report_date=date(2025, 1, 2), verified=False, revenue=101.0, ebit=20.0),
            _curated(report_date=date(2020, 12, 31), revenue=50.0),
        ),
    )
    revenue = result.filter(pl.col("primitive") == "revenue").row(0, named=True)
    ebit = result.filter(pl.col("primitive") == "ebit").row(0, named=True)
    assert set(result["report_date"]) == {date(2024, 12, 31)}
    assert (revenue["difference"], revenue["verified"]) == (1.0, False)
    assert (ebit["yfinance_value"], ebit["curated_value"], ebit["difference"]) == (None, 20.0, None)


def test_curated_only_primitives_derive_fcf_eps_payout_and_valuation() -> None:
    raw = _curated_frame(_raw_curated())
    engine = MetricsEngine()
    fundamental = engine.calculate_fundamental_metrics(raw)
    row = fundamental.row(0, named=True)
    assert (row["free_cash_flow"], row["diluted_eps"]) == (70.0, 2.0)
    signed_capex = raw.with_columns(pl.lit(30.0).alias("capital_expenditure"))
    assert engine.calculate_fundamental_metrics(signed_capex)["free_cash_flow"].item() == 130.0
    assert row["cash_conversion_ratio"] == 3.5
    assert (row["dividend_payout_ratio"], row["buyback_payout_ratio"]) == (0.1, 0.1)
    assert row["total_payout_ratio"] == 0.2
    prices = _prices(date(2025, 1, 2), date(2025, 3, 31))
    valuation = engine.calculate_valuation_metrics(_metadata(), prices, fundamental)
    point_in_time = engine.calculate_valuation_metrics(
        _metadata(), prices, fundamental, time_alignment="point_in_time"
    )
    assert valuation["pe_ratio"].to_list() == [12.5, 12.5]
    assert valuation["fcf_yield"].to_list() == [0.28, 0.28]
    assert point_in_time["pe_ratio"].to_list() == [None, 12.5]
    for shares in (0.0, -1.0, float("inf"), float("nan")):
        invalid = engine.calculate_fundamental_metrics(
            raw.with_columns(pl.lit(shares, dtype=pl.Float64).alias("diluted_average_shares"))
        )
        assert invalid["diluted_eps"].item() is None


def test_roce_denominator_guards() -> None:
    def roce(assets: float, liabilities: float, ebit: float = 20.0) -> float | None:
        frame = _provider(total_assets=assets, total_current_liabilities=liabilities, ebit=ebit)
        return MetricsEngine().calculate_fundamental_metrics(frame)["roce"].item()

    assert [roce(100.0, 100.0), roce(100.0, 120.0)] == [None, None]
    assert [roce(float("inf"), 0.0), roce(float("nan"), 0.0)] == [None, None]
    assert roce(200.0, 100.0, -20.0) == -0.2


def test_allocation_ratios_reject_non_finite_denominators() -> None:
    result = MetricsEngine().calculate_fundamental_metrics(
        _provider(free_cash_flow=float("inf"), net_income=float("inf"), cash_dividends_paid=-10.0)
    )
    row = result.row(0, named=True)
    assert all(
        row[name] is None
        for name in ("dividend_payout_ratio", "total_payout_ratio", "cash_conversion_ratio")
    )


def test_market_dataset_merges_before_metrics_and_stamps_files(tmp_path: Path) -> None:
    settings = AppSettings(base_dir=tmp_path / "prod", curated_dir=tmp_path / "curated")
    _mkdirs(settings.metadata_dir, settings.prices_dir, settings.curated_dir)
    _mkdirs(settings.fundamentals_dir / "annual")
    _metadata().write_parquet(settings.metadata_dir / "asset_metadata.parquet")
    _provider(total_assets=200.0, total_current_liabilities=100.0).write_parquet(
        settings.fundamentals_dir / "annual/fundamentals_TEST.parquet"
    )
    _write(settings.curated_dir / "TEST.json", _curated(ebit=20.0))
    dataset = load_market_dataset(settings, LandingPageConfig())
    row = dataset.fundamentals.row(0, named=True)
    assert (row["ebit"], row["roce"], row["fundamental_source"]) == (20.0, 0.2, "mixed")
    assert dataset.curated_stamp == curated_file_stamp(settings.curated_dir)


def test_market_dataset_calculates_rolling_growth_before_export_truncation(tmp_path: Path) -> None:
    settings = AppSettings(base_dir=tmp_path / "prod", curated_dir=tmp_path / "curated")
    _mkdirs(
        settings.metadata_dir,
        settings.prices_dir,
        settings.curated_dir,
        settings.fundamentals_dir / "annual",
    )
    _metadata().write_parquet(settings.metadata_dir / "asset_metadata.parquet")
    provider = pl.concat(
        [
            _provider(report_date=date(year, 12, 31), revenue=revenue)
            for year, revenue in ((2022, 110.0), (2023, 121.0), (2024, 133.1))
        ]
    )
    provider.write_parquet(settings.fundamentals_dir / "annual/fundamentals_TEST.parquet")
    _write(
        settings.curated_dir / "TEST.json",
        _curated(report_date=date(2021, 12, 31), revenue=100.0),
    )

    dataset = load_market_dataset(settings, LandingPageConfig())
    latest = dataset.fundamentals.sort("report_date").tail(1)
    assert latest["revenue_growth_5y_avg"].item() == pytest.approx(0.1)

    export = build_stock_context(
        dataset, FXEngine(dataset.prices), ["TEST"], ["fundamentals"], annual_years=1
    )["fundamentals"]
    assert len(export["data"]) == 1
    row = dict(zip(export["columns"], export["data"][0], strict=True))
    assert row["report_date"] == "2024-12-31"
    assert row["revenue_growth_5y_avg"] == 0.1
    json.dumps(export, allow_nan=False)


def test_streamlit_cache_refreshes_on_curated_add_edit_delete(tmp_path: Path) -> None:
    config, curated = _dashboard_fixture(tmp_path)
    clear_dashboard_data()
    first = load_dashboard_data(config).data
    assert first.fundamentals.is_empty()
    assert first.fundamentals.schema["revenue_growth_5y_avg"] == pl.Float64
    path = curated / "TEST.json"
    row = _raw_curated(net_income=10.0, operating_cash_flow=60.0, diluted_average_shares=5.0)
    _write(path, row)
    added = load_dashboard_data(config).data
    assert added.load_id != first.load_id and added.fundamentals["roce"].item() == 0.2
    assert load_dashboard_data(config).data.load_id == added.load_id
    _write(path, {**row, "ebit": 40.0})
    stat = path.stat()
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000))
    edited = load_dashboard_data(config).data
    assert edited.load_id != added.load_id and edited.fundamentals["roce"].item() == 0.4
    path.unlink()
    deleted = load_dashboard_data(config).data
    assert deleted.load_id != edited.load_id and deleted.fundamentals.is_empty()
    clear_dashboard_data()
